"""SQLite layer for deal-monitor (Phase 2.1).

Every connection applies:
    PRAGMA journal_mode=WAL;
    PRAGMA synchronous=NORMAL;
    PRAGMA busy_timeout=5000;

No existing data is ever dropped or cleared. Phase 2.1 additions:
  * price_history is an append-only immutable quote snapshot ledger
    (daily lows are derived on read via DATE(created_at,'+8 hours') MIN()).
  * alert_pending + extended notify_queue: atomic placeholder delivery / delivery-time cooldown.
  * parse_cache: exact title+summary LLM spec parse reuse.
  * event_log pending state: raw payload is durably persisted before background LLM work.
  * observability helpers for /healthz and /status.
"""
from __future__ import annotations

import json
import math
import sqlite3
import time
import unicodedata
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from app.models import RawDeal
from app.prefilter import PrefilterResult, find_dynamic_block
from app.deal_validation import (
    GLOBAL_EXCLUDED_REASON,
    PRICE_CONFLICT_REASONS,
    detect_pre_model_price_conflict,
    global_product_exclusion_reason,
)
from app.identity_compat import lookup_identity_variants

WECOM_QUEUE_PREFIX = "wecom:"
WECOM_PRODUCT_QUEUE_KINDS = frozenset(
    {"wecom:hot", "wecom:normal", "wecom:price_drop", "wecom:spec_warning"}
)
WECOM_WATCH_QUEUE_KIND = "wecom:watch_alert"
WECOM_STEAL_QUEUE_KIND = "wecom:steal_alert"
WECOM_QUEUE_KINDS = frozenset(
    WECOM_PRODUCT_QUEUE_KINDS | {WECOM_WATCH_QUEUE_KIND, WECOM_STEAL_QUEUE_KIND}
)

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS price_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    category TEXT NOT NULL,
    brand TEXT NOT NULL,
    product_key TEXT NOT NULL,
    brand_tier TEXT,
    cash_unit_price REAL NOT NULL,
    effective_unit_price REAL,
    standard_unit_label TEXT NOT NULL,
    total_standard_units REAL,
    total_amount_text TEXT,
    platform TEXT,
    raw_title TEXT,
    is_deleted INTEGER DEFAULT 0,
    created_at INTEGER NOT NULL,
    tissue_size TEXT,
    tissue_layers INTEGER,
    is_genuine_import INTEGER DEFAULT 0,
    price_scope TEXT,
    rebate_scope TEXT,
    rebate_value REAL,
    price_already_after_rebate INTEGER DEFAULT 0,
    packs_per_item INTEGER,
    buy_quantity INTEGER,
    unit_spec_value REAL,
    unit_spec_unit TEXT,
    cash_total_price REAL,
    effective_total_price REAL,
    cash_total_cents INTEGER,
    rebate_cents INTEGER,
    effective_total_cents INTEGER,
    rebate_points_text TEXT,
    evidence_quotes TEXT,
    calc_version TEXT,
    source_url TEXT,
    xianbao_post_id TEXT,
    event_id INTEGER
);
CREATE INDEX IF NOT EXISTS idx_ph_lookup ON price_history(brand, category, is_deleted, created_at);
CREATE INDEX IF NOT EXISTS idx_ph_cat ON price_history(category, brand_tier, is_deleted, created_at);

CREATE TABLE IF NOT EXISTS product_price_memory (
    memory_key TEXT PRIMARY KEY,
    brand TEXT NOT NULL,
    category TEXT NOT NULL,
    series_or_product TEXT NOT NULL,
    spec_hint TEXT NOT NULL,
    last_price_cents INTEGER NOT NULL,
    min_price_cents INTEGER NOT NULL,
    last_seen_at INTEGER NOT NULL,
    last_spec_text TEXT,
    last_source TEXT,
    last_url TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ppm_lookup ON product_price_memory(brand, category, updated_at);

CREATE TABLE IF NOT EXISTS price_memory_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    memory_key TEXT NOT NULL,
    brand TEXT,
    category TEXT,
    series_or_product TEXT,
    spec_hint TEXT,
    event_id INTEGER,
    card_id TEXT,
    price_cents INTEGER NOT NULL,
    observed_at INTEGER NOT NULL,
    is_deleted INTEGER NOT NULL DEFAULT 0,
    spec_text TEXT,
    source TEXT,
    url TEXT,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pmo_key ON price_memory_observations(memory_key, is_deleted, observed_at);

CREATE TABLE IF NOT EXISTS purchase_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    price_history_id INTEGER,
    category TEXT NOT NULL,
    brand TEXT NOT NULL,
    product_key TEXT NOT NULL,
    cash_unit_price REAL NOT NULL,
    standard_unit_label TEXT NOT NULL,
    actual_total_price REAL,
    total_standard_units REAL,
    total_amount_text TEXT,
    platform TEXT,
    note TEXT,
    bought_at INTEGER NOT NULL,
    card_id TEXT,
    chat_id INTEGER,
    series_or_product TEXT,
    item_match_key TEXT,
    spec_summary TEXT,
    cash_total_cents INTEGER,
    rebate_expected_cents INTEGER,
    rebate_received_cents INTEGER,
    effective_total_cents INTEGER,
    buy_quantity INTEGER,
    units_per_order REAL,
    rebate_scope TEXT,
    version INTEGER DEFAULT 1,
    is_deleted INTEGER DEFAULT 0,
    effective_unit_price REAL,
    source TEXT,
    restored_at INTEGER,
    reference_unit_price REAL,
    reference_sample_days INTEGER,
    reference_algo_version TEXT,
    tissue_size TEXT,
    tissue_layers INTEGER
);
CREATE INDEX IF NOT EXISTS idx_purchase_lookup ON purchase_history(brand, category, bought_at);
CREATE INDEX IF NOT EXISTS idx_purchase_cat ON purchase_history(category, bought_at);

CREATE TABLE IF NOT EXISTS card_snapshots (
    card_id TEXT PRIMARY KEY,
    event_id INTEGER,
    price_history_id INTEGER,
    chat_id INTEGER,
    message_id INTEGER,
    tier TEXT,
    card_kind TEXT DEFAULT 'deal',
    product_name TEXT,
    brand TEXT,
    category TEXT,
    series_or_product TEXT,
    platform TEXT,
    spec_summary TEXT,
    price_scope TEXT,
    rebate_scope TEXT,
    price_already_after_rebate INTEGER DEFAULT 0,
    unit_spec_value REAL,
    unit_spec_unit TEXT,
    packs_per_item INTEGER,
    buy_quantity INTEGER,
    units_per_order REAL,
    order_total_known INTEGER DEFAULT 0,
    can_oneclick_buy INTEGER DEFAULT 0,
    cash_total_cents INTEGER,
    rebate_cash_cents INTEGER,
    effective_total_cents INTEGER,
    cash_unit_price REAL,
    effective_unit_price REAL,
    total_standard_units REAL,
    standard_unit_label TEXT,
    rebate_desc TEXT,
    rebate_points_text TEXT,
    tissue_size TEXT,
    tissue_layers INTEGER,
    partial_unit_price REAL,
    partial_unit_suffix TEXT,
    partial_spec_text TEXT,
    source TEXT,
    source_url TEXT,
    buy_url TEXT,
    post_id TEXT,
    main_image_url TEXT,
    detail_image_url TEXT,
    buy_steps_json TEXT,
    how_to_buy TEXT,
    taokouling TEXT,
    region_text TEXT,
    region_warning INTEGER DEFAULT 0,
    history_low TEXT,
    classification_reasons TEXT,
    risk_flags_json TEXT,
    comparison_source TEXT,
    cold_baseline_unit REAL,
    cohort_days INTEGER,
    cohort_median_unit REAL,
    size_missing_warning INTEGER,
    personal_compare_json TEXT,
    memory_compare_json TEXT,
    item_match_key TEXT,
    media_role TEXT DEFAULT 'product',
    how_open INTEGER DEFAULT 0,
    is_photo INTEGER DEFAULT 0,
    created_at INTEGER NOT NULL,
    updated_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_card_snapshots_event ON card_snapshots(event_id);
CREATE INDEX IF NOT EXISTS idx_card_snapshots_price ON card_snapshots(price_history_id);

CREATE TABLE IF NOT EXISTS media_cache (
    source TEXT NOT NULL,
    post_id TEXT NOT NULL,
    media_role TEXT NOT NULL,
    source_url TEXT,
    telegram_file_id TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (source, post_id, media_role)
);

CREATE TABLE IF NOT EXISTS deal_feedback (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    card_id TEXT,
    price_history_id INTEGER,
    feedback_type TEXT NOT NULL,
    chat_id INTEGER,
    note TEXT,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_feedback_card ON deal_feedback(card_id, feedback_type, chat_id);

CREATE TABLE IF NOT EXISTS bot_sessions (
    chat_id INTEGER NOT NULL,
    purchase_id INTEGER NOT NULL DEFAULT 0,
    field TEXT NOT NULL,
    prompt_message_id INTEGER,
    expires_at INTEGER NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    updated_at INTEGER NOT NULL,
    card_id TEXT,
    PRIMARY KEY (chat_id, purchase_id, field)
);

CREATE TABLE IF NOT EXISTS item_mutes (
    item_match_key TEXT PRIMARY KEY,
    label TEXT,
    muted_until INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS alert_dedup (
    dedup_key TEXT PRIMARY KEY,
    last_unit_price REAL,
    last_pushed_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS alert_pending (
    dedup_key TEXT PRIMARY KEY,
    unit_price REAL,
    queue_id INTEGER,
    event_id INTEGER,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_alert_pending_queue ON alert_pending(queue_id);

CREATE TABLE IF NOT EXISTS daily_digest (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dedup_key TEXT NOT NULL,
    category TEXT NOT NULL,
    cash_unit_price REAL NOT NULL,
    summary_markdown TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    sent INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_digest_unsent ON daily_digest(sent, created_at);

CREATE TABLE IF NOT EXISTS category_state (
    category TEXT PRIMARY KEY,
    stock_mode TEXT NOT NULL DEFAULT 'normal',
    until_ts INTEGER,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS event_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT,
    raw_title TEXT,
    raw_payload TEXT NOT NULL,
    llm_json TEXT,
    decision TEXT NOT NULL,
    reason TEXT,
    created_at INTEGER NOT NULL,
    llm_model TEXT,
    prompt_version TEXT,
    calc_version TEXT,
    processing_status TEXT NOT NULL DEFAULT 'done',
    processed_at INTEGER,
    cache_hit INTEGER DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_event_created ON event_log(created_at);
CREATE INDEX IF NOT EXISTS idx_event_decision ON event_log(decision, created_at);

CREATE TABLE IF NOT EXISTS dynamic_blocklist (
    keyword TEXT PRIMARY KEY,
    created_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS custom_watches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    keyword TEXT NOT NULL UNIQUE,
    max_price_cents INTEGER,
    hit_count INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    baseline_status TEXT NOT NULL DEFAULT 'ready',
    last_polled_at INTEGER
);

CREATE TABLE IF NOT EXISTS watch_seen (
    seen_key TEXT PRIMARY KEY,
    watch_id INTEGER NOT NULL,
    first_seen_at INTEGER NOT NULL,
    last_seen_at INTEGER,
    last_price_cents INTEGER,
    notified_at INTEGER
);

CREATE TABLE IF NOT EXISTS notify_queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id INTEGER,
    chat_id INTEGER,
    html_text TEXT NOT NULL,
    reply_markup_json TEXT,
    status TEXT NOT NULL DEFAULT 'pending',
    retry_count INTEGER NOT NULL DEFAULT 0,
    next_retry_at INTEGER,
    expires_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    kind TEXT,
    dedup_key TEXT,
    unit_price REAL,
    claimed_at INTEGER,
    sent_at INTEGER,
    card_id TEXT,
    version INTEGER NOT NULL DEFAULT 1,
    parent_queue_id INTEGER,
    last_error TEXT,
    watch_id INTEGER,
    watch_version INTEGER,
    source TEXT,
    source_article_id TEXT
);
CREATE INDEX IF NOT EXISTS idx_notify_due ON notify_queue(status, next_retry_at);

CREATE TABLE IF NOT EXISTS llm_usage (
    day TEXT PRIMARY KEY,
    calls INTEGER NOT NULL DEFAULT 0,
    notified INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS parse_cache (
    text_key TEXT PRIMARY KEY,
    llm_json TEXT NOT NULL,
    llm_model TEXT,
    prompt_version TEXT,
    calc_version TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    hit_count INTEGER NOT NULL DEFAULT 0
);
"""

EXPECTED_TABLES = (
    "alert_dedup",
    "alert_pending",
    "bot_sessions",
    "card_snapshots",
    "category_state",
    "custom_watches",
    "daily_digest",
    "deal_feedback",
    "dynamic_blocklist",
    "event_log",
    "item_mutes",
    "llm_usage",
    "media_cache",
    "notify_queue",
    "parse_cache",
    "price_history",
    "price_memory_observations",
    "product_price_memory",
    "purchase_history",
    "watch_seen",
)

_MIGRATION_COLUMNS: dict[str, tuple[tuple[str, str], ...]] = {
    "price_history": (
        ("tissue_size", "TEXT"),
        ("tissue_layers", "INTEGER"),
        ("is_genuine_import", "INTEGER DEFAULT 0"),
        ("price_scope", "TEXT"),
        ("rebate_scope", "TEXT"),
        ("rebate_value", "REAL"),
        ("price_already_after_rebate", "INTEGER DEFAULT 0"),
        ("packs_per_item", "INTEGER"),
        ("buy_quantity", "INTEGER"),
        ("unit_spec_value", "REAL"),
        ("unit_spec_unit", "TEXT"),
        ("cash_total_price", "REAL"),
        ("effective_total_price", "REAL"),
        ("cash_total_cents", "INTEGER"),
        ("rebate_cents", "INTEGER"),
        ("effective_total_cents", "INTEGER"),
        ("rebate_points_text", "TEXT"),
        ("evidence_quotes", "TEXT"),
        ("calc_version", "TEXT"),
        ("source_url", "TEXT"),
        ("xianbao_post_id", "TEXT"),
        ("event_id", "INTEGER"),
    ),
    "card_snapshots": (
        ("buy_url", "TEXT"),
        ("memory_compare_json", "TEXT"),
        ("risk_flags_json", "TEXT"),
        ("comparison_source", "TEXT"),
        ("cold_baseline_unit", "REAL"),
        ("cohort_days", "INTEGER"),
        ("cohort_median_unit", "REAL"),
        ("size_missing_warning", "INTEGER"),
    ),
    "custom_watches": (
        ("version", "INTEGER NOT NULL DEFAULT 1"),
        ("baseline_status", "TEXT NOT NULL DEFAULT 'ready'"),
        ("last_polled_at", "INTEGER"),
    ),
    "watch_seen": (
        ("last_seen_at", "INTEGER"),
        ("last_price_cents", "INTEGER"),
        ("notified_at", "INTEGER"),
    ),
    "parse_cache": (
        ("calc_version", "TEXT"),
    ),
    "event_log": (
        ("llm_model", "TEXT"),
        ("prompt_version", "TEXT"),
        ("calc_version", "TEXT"),
        ("processing_status", "TEXT NOT NULL DEFAULT 'done'"),
        ("processed_at", "INTEGER"),
        ("cache_hit", "INTEGER DEFAULT 0"),
    ),
    "notify_queue": (
        ("kind", "TEXT"),
        ("dedup_key", "TEXT"),
        ("unit_price", "REAL"),
        ("claimed_at", "INTEGER"),
        ("sent_at", "INTEGER"),
        ("card_id", "TEXT"),
        ("version", "INTEGER NOT NULL DEFAULT 1"),
        ("parent_queue_id", "INTEGER"),
        ("last_error", "TEXT"),
        ("watch_id", "INTEGER"),
        ("watch_version", "INTEGER"),
        ("source", "TEXT"),
        ("source_article_id", "TEXT"),
    ),
    "bot_sessions": (("card_id", "TEXT"),),
    "purchase_history": (
        ("card_id", "TEXT"),
        ("chat_id", "INTEGER"),
        ("series_or_product", "TEXT"),
        ("item_match_key", "TEXT"),
        ("spec_summary", "TEXT"),
        ("cash_total_cents", "INTEGER"),
        ("rebate_expected_cents", "INTEGER"),
        ("rebate_received_cents", "INTEGER"),
        ("effective_total_cents", "INTEGER"),
        ("buy_quantity", "INTEGER"),
        ("units_per_order", "REAL"),
        ("rebate_scope", "TEXT"),
        ("version", "INTEGER DEFAULT 1"),
        ("is_deleted", "INTEGER DEFAULT 0"),
        ("effective_unit_price", "REAL"),
        ("source", "TEXT"),
        ("restored_at", "INTEGER"),
        ("reference_unit_price", "REAL"),
        ("reference_sample_days", "INTEGER"),
        ("reference_algo_version", "TEXT"),
        ("tissue_size", "TEXT"),
        ("tissue_layers", "INTEGER"),
    ),
}

DECISION_SAMPLED = "sampled"
DECISION_ACCEPTED = "accepted"
DECISION_PENDING = "pending"
DECISION_DROPPED_DEDUP = "dropped_dedup"
DECISION_DROPPED_RULE = "dropped_rule"
DECISION_DROPPED_GATE = "dropped_gate"
DECISION_DROPPED_DYNAMIC_BLOCK = "dropped_dynamic_block"
DECISION_DROPPED_NON_IMPORT = "dropped_non_import"
DECISION_DROPPED_NON_TARGET = "dropped_non_target"
DECISION_DROPPED_UNPRICEABLE = "dropped_unpriceable"
DECISION_ANALYZED = "analyzed"

LLM_OK_DECISIONS = (
    DECISION_ANALYZED,
    DECISION_DROPPED_NON_TARGET,
    DECISION_DROPPED_NON_IMPORT,
    DECISION_DROPPED_UNPRICEABLE,
)

COOLDOWN_SPEC_PREFIXES = ("spec:", "ref:")


def connect(db_path: str | Path, *, timeout: float = 5.0) -> sqlite3.Connection:
    """Open a new connection and apply the required PRAGMAs on every connect."""
    path = Path(db_path)
    if path.parent and str(path.parent) not in ("", "."):
        path.parent.mkdir(parents=True, exist_ok=True)
    timeout_value = max(0.05, float(timeout))
    conn = sqlite3.connect(str(path), timeout=timeout_value, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute(f"PRAGMA busy_timeout={max(1, int(timeout_value * 1000))}")
    return conn


def is_sqlite_lock_error(exc: BaseException | None) -> bool:
    """True only for SQLite BUSY/LOCKED errors (incl. extended codes), never other errors."""
    if not isinstance(exc, sqlite3.OperationalError):
        return False
    code = getattr(exc, "sqlite_errorcode", None)
    name = str(getattr(exc, "sqlite_errorname", "") or "").upper()
    if isinstance(code, int):
        primary = int(code) & 0xFF
        if primary in (5, 6):
            return True
        if primary != 0:
            return False
    if name in {"SQLITE_BUSY", "SQLITE_LOCKED"} or name.startswith(("SQLITE_BUSY_", "SQLITE_LOCKED_")):
        return True
    if code is not None or name:
        return False
    msg = str(exc).lower()
    return any(
        token in msg
        for token in (
            "database is locked",
            "database table is locked",
            "database schema is locked",
            "database is busy",
        )
    )


def _ensure_column(conn: sqlite3.Connection, table: str, column: str, decl: str) -> None:
    cols = {str(row[1]) for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}
    if column not in cols:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {decl}")


def _backfill_tissue_sizes(conn: sqlite3.Connection) -> None:
    """Losslessly canonicalize old tissue_size values (M / 中码 / 133*195mm ...)."""
    try:
        from app.calculator import normalize_tissue_size
    except Exception:  # pragma: no cover - defensive
        return
    rows = conn.execute(
        "SELECT id, tissue_size FROM price_history WHERE tissue_size IS NOT NULL AND tissue_size != ''"
    ).fetchall()
    for row in rows:
        old = row["tissue_size"]
        new = normalize_tissue_size(old)
        if new != old:
            conn.execute("UPDATE price_history SET tissue_size = ? WHERE id = ?", (new, int(row["id"])))


def _backfill_price_memory_observations(conn: sqlite3.Connection) -> None:
    """Preserve pre-v1.1.3 aggregate memory rows by seeding observation history once."""
    try:
        rows = conn.execute("SELECT * FROM product_price_memory").fetchall()
    except Exception:
        return
    for row in rows:
        key = str(row["memory_key"] or "").strip()
        if not key:
            continue
        existing = conn.execute(
            "SELECT COUNT(*) AS c FROM price_memory_observations WHERE memory_key = ?", (key,)
        ).fetchone()
        if existing is not None and int(existing["c"] or 0) > 0:
            continue
        last = int(row["last_price_cents"] or 0)
        if last <= 0:
            continue
        min_price = int(row["min_price_cents"] or last)
        if min_price <= 0:
            min_price = last
        last_seen = int(row["last_seen_at"] or row["updated_at"] or row["created_at"] or 0)
        created_at = int(row["created_at"] or last_seen)
        shared = (
            key, row["brand"], row["category"], row["series_or_product"], row["spec_hint"],
            row["last_spec_text"], row["last_source"], row["last_url"], created_at,
        )
        if min_price < last:
            conn.execute(
                """
                INSERT INTO price_memory_observations (
                    memory_key, brand, category, series_or_product, spec_hint,
                    event_id, card_id, price_cents, observed_at, is_deleted,
                    spec_text, source, url, created_at
                ) VALUES (?, ?, ?, ?, ?, NULL, NULL, ?, ?, 0, ?, ?, ?, ?)
                """,
                shared[:5] + (min_price, max(0, last_seen - 1), shared[5], shared[6], shared[7], shared[8]),
            )
        conn.execute(
            """
            INSERT INTO price_memory_observations (
                memory_key, brand, category, series_or_product, spec_hint,
                event_id, card_id, price_cents, observed_at, is_deleted,
                spec_text, source, url, created_at
            ) VALUES (?, ?, ?, ?, ?, NULL, NULL, ?, ?, 0, ?, ?, ?, ?)
            """,
            shared[:5] + (last, last_seen, shared[5], shared[6], shared[7], shared[8]),
        )


def init_db(db_path: str | Path) -> None:
    """Create all tables/indexes and migrate old databases without clearing data."""
    with closing(connect(db_path)) as conn:
        conn.executescript(SCHEMA_SQL)
        for table, columns in _MIGRATION_COLUMNS.items():
            for column, decl in columns:
                _ensure_column(conn, table, column, decl)
        _backfill_price_memory_observations(conn)
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ph_tissue ON price_history(brand, category, product_key, standard_unit_label, tissue_size, created_at)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_ph_quote ON price_history(brand, category, product_key, standard_unit_label, is_deleted, created_at)"
        )
        conn.execute("CREATE INDEX IF NOT EXISTS idx_event_status ON event_log(processing_status, id)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_notify_dedup ON notify_queue(dedup_key, status)")
        conn.execute("CREATE INDEX IF NOT EXISTS idx_alert_pending_queue ON alert_pending(queue_id)")
        conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_purchase_card_chat ON purchase_history(card_id, chat_id) WHERE card_id IS NOT NULL"
        )
        conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_feedback_unique ON deal_feedback(card_id, feedback_type, chat_id)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_purchase_match ON purchase_history(item_match_key, is_deleted, bought_at)"
        )
        # v1.1.7: event-linked idempotency (NULL for all legacy rows => safe migration).
        conn.execute(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_ph_event_id ON price_history(event_id) WHERE event_id IS NOT NULL"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_pmo_event_id ON price_memory_observations(event_id)"
        )
        _backfill_tissue_sizes(conn)


def get_table_names(conn: sqlite3.Connection) -> list[str]:
    rows = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()
    return [str(row["name"]) for row in rows]


def check_db_health(db_path: str | Path) -> tuple[bool, str, str]:
    """Return (ok, journal_mode, error_message)."""
    try:
        with closing(connect(db_path)) as conn:
            mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower()
            conn.execute("SELECT 1").fetchone()
            return True, mode, ""
    except Exception as exc:  # pragma: no cover - defensive
        return False, "", str(exc)


def _rollback_quietly(conn: sqlite3.Connection) -> None:
    try:
        conn.execute("ROLLBACK")
    except sqlite3.Error:
        pass


@dataclass
class IngestResult:
    event_id: int
    decision: str
    deduped: bool
    reason: str


def ingest_event(
    db_path: str | Path,
    *,
    deal: RawDeal,
    prefilter: PrefilterResult,
    dedup_key: str,
    window_seconds: int,
    dry_run: bool,
    now: int | None = None,
) -> IngestResult:
    """Legacy Phase 1 helper (kept for unit tests): raw dedup -> blacklist -> sampled/accepted."""
    timestamp = int(time.time() if now is None else now)
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT last_pushed_at FROM alert_dedup WHERE dedup_key = ?", (dedup_key,)
            ).fetchone()
            is_duplicate = row is not None and (timestamp - int(row["last_pushed_at"])) < int(window_seconds)

            if is_duplicate:
                decision = DECISION_DROPPED_DEDUP
                deduped = True
                reason = f"dedup_hit:{dedup_key[:24]}"
            else:
                conn.execute(
                    """
                    INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
                    VALUES (?, NULL, ?)
                    ON CONFLICT(dedup_key) DO UPDATE SET last_pushed_at = excluded.last_pushed_at
                    """,
                    (dedup_key, timestamp),
                )
                deduped = False
                if prefilter.blacklist_hits:
                    decision = DECISION_DROPPED_RULE
                    reason = "blacklist:" + ",".join(prefilter.blacklist_hits)
                elif dry_run:
                    decision = DECISION_SAMPLED
                    reason = f"prefilter:{prefilter.tag_summary}"
                else:
                    decision = DECISION_ACCEPTED
                    reason = f"prefilter:{prefilter.tag_summary};phase1_no_push"

            cursor = conn.execute(
                """
                INSERT INTO event_log (source, raw_title, raw_payload, llm_json, decision, reason, created_at)
                VALUES (?, ?, ?, NULL, ?, ?, ?)
                """,
                (
                    deal.source,
                    deal.title[:512],
                    deal.raw_payload,
                    decision,
                    reason[:1024],
                    timestamp,
                ),
            )
            event_id = int(cursor.lastrowid)
            conn.execute("COMMIT")
        except Exception:
            _rollback_quietly(conn)
            raise

    return IngestResult(event_id=event_id, decision=decision, deduped=deduped, reason=reason)


# ---------------------------------------------------------------------------
# Raw fingerprint dedup + event_log
# ---------------------------------------------------------------------------
def claim_raw_dedup(
    db_path: str | Path, dedup_key: str, window_seconds: int, now: int | None = None
) -> tuple[bool, int | None]:
    """Atomically check+claim a raw:* fingerprint. Returns (is_duplicate, prev_ts)."""
    timestamp = int(time.time() if now is None else now)
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT last_pushed_at FROM alert_dedup WHERE dedup_key = ?", (dedup_key,)
            ).fetchone()
            if row is not None and (timestamp - int(row["last_pushed_at"])) < int(window_seconds):
                conn.execute("COMMIT")
                return True, int(row["last_pushed_at"])
            conn.execute(
                """
                INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
                VALUES (?, NULL, ?)
                ON CONFLICT(dedup_key) DO UPDATE SET last_pushed_at = excluded.last_pushed_at
                """,
                (dedup_key, timestamp),
            )
            conn.execute("COMMIT")
            return False, (int(row["last_pushed_at"]) if row is not None else None)
        except Exception:
            _rollback_quietly(conn)
            raise


def insert_event(
    db_path: str | Path,
    *,
    deal: RawDeal,
    decision: str,
    reason: str,
    llm_json: str | None = None,
    llm_model: str | None = None,
    prompt_version: str | None = None,
    calc_version: str | None = None,
    now: int | None = None,
    processing_status: str | None = None,
    processed_at: int | None = None,
    cache_hit: bool = False,
) -> int:
    timestamp = int(time.time() if now is None else now)
    status = processing_status or ("pending" if decision == DECISION_PENDING else "done")
    with closing(connect(db_path)) as conn:
        cursor = conn.execute(
            """
            INSERT INTO event_log (
                source, raw_title, raw_payload, llm_json, decision, reason, created_at,
                llm_model, prompt_version, calc_version, processing_status, processed_at, cache_hit
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                deal.source,
                deal.title[:512],
                deal.raw_payload,
                llm_json,
                decision,
                (reason or "")[:2048],
                timestamp,
                llm_model,
                prompt_version,
                calc_version,
                status,
                processed_at,
                1 if cache_hit else 0,
            ),
        )
        return int(cursor.lastrowid)


@dataclass
class IngestOutcome:
    event_id: int
    decision: str
    reason: str
    deduped: bool
    pending: bool
    watch_result: dict[str, Any] | None = None


def ingest_webhook_deal(
    db_path: str | Path,
    *,
    deal: RawDeal,
    prefilter: PrefilterResult,
    gate_reason: str | None,
    dedup_key: str,
    window_seconds: int,
    now: int,
    llm_enabled: bool,
    watch_direct: dict[str, Any] | None = None,
    rules: Any = None,
) -> IngestOutcome:
    """Single short transaction: dynamic blocklist -> raw dedup -> blacklist/gate -> persist raw.

    Everything that does not require the network is decided here. When the deal must go
    through DeepSeek, the raw payload is persisted immediately as decision='pending' /
    processing_status='pending' (plus the raw dedup claim) before returning 200.
    """
    timestamp = int(now)
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")

            # 1) Dynamic global blocklist (title + summary, immediate; highest priority)
            keywords = [
                str(r["keyword"])
                for r in conn.execute(
                    "SELECT keyword FROM dynamic_blocklist ORDER BY created_at ASC, keyword ASC"
                ).fetchall()
            ]
            dynamic_keyword = find_dynamic_block(deal.title, deal.summary, keywords) if keywords else ""
            if dynamic_keyword:
                decision = DECISION_DROPPED_DYNAMIC_BLOCK
                reason = f"dynamic_block:{dynamic_keyword}"
                cur = conn.execute(
                    """
                    INSERT INTO event_log (source, raw_title, raw_payload, llm_json, decision, reason, created_at, processing_status)
                    VALUES (?, ?, ?, NULL, ?, ?, ?, 'done')
                    """,
                    (deal.source, deal.title[:512], deal.raw_payload, decision, reason[:2048], timestamp),
                )
                event_id = int(cur.lastrowid)
                conn.execute("COMMIT")
                return IngestOutcome(event_id, decision, reason, False, False)

            # 2) Raw exact-repost fingerprint dedup (same transaction as the claim)
            row = conn.execute(
                "SELECT last_pushed_at FROM alert_dedup WHERE dedup_key = ?", (dedup_key,)
            ).fetchone()
            if row is not None and (timestamp - int(row["last_pushed_at"])) < int(window_seconds):
                decision = DECISION_DROPPED_DEDUP
                reason = f"dedup_hit:{dedup_key[:24]}"
                cur = conn.execute(
                    """
                    INSERT INTO event_log (source, raw_title, raw_payload, llm_json, decision, reason, created_at, processing_status)
                    VALUES (?, ?, ?, NULL, ?, ?, ?, 'done')
                    """,
                    (deal.source, deal.title[:512], deal.raw_payload, decision, reason[:2048], timestamp),
                )
                event_id = int(cur.lastrowid)
                conn.execute("COMMIT")
                return IngestOutcome(event_id, decision, reason, True, False)

            conn.execute(
                """
                INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
                VALUES (?, NULL, ?)
                ON CONFLICT(dedup_key) DO UPDATE SET last_pushed_at = excluded.last_pushed_at
                """,
                (dedup_key, timestamp),
            )

            pending = False
            processing_status = "done"
            rules_obj = rules
            if rules_obj is None and isinstance(watch_direct, dict):
                rules_obj = watch_direct.get("rules")
            global_hit = global_product_exclusion_reason(
                title=getattr(deal, "title", "") or "",
                summary=getattr(deal, "summary", "") or "",
                content=getattr(deal, "content", "") or "",
                rules=rules_obj,
            )
            if not global_hit and gate_reason == GLOBAL_EXCLUDED_REASON:
                global_hit = GLOBAL_EXCLUDED_REASON
            price_conflict = detect_pre_model_price_conflict(
                getattr(deal, "title", "") or "",
                getattr(deal, "summary", "") or "",
                getattr(deal, "price_raw", "") or "",
            )
            if price_conflict is None and gate_reason in PRICE_CONFLICT_REASONS:
                price_conflict = gate_reason
            if global_hit:
                decision = DECISION_DROPPED_RULE
                reason = GLOBAL_EXCLUDED_REASON
            elif price_conflict in PRICE_CONFLICT_REASONS:
                decision = DECISION_DROPPED_UNPRICEABLE
                reason = price_conflict
            elif prefilter.blacklist_hits:
                decision = DECISION_DROPPED_RULE
                reason = "blacklist:" + ",".join(prefilter.blacklist_hits)
            elif gate_reason:
                decision = DECISION_DROPPED_GATE
                reason = f"gate:{gate_reason}"
            elif not llm_enabled:
                decision = DECISION_SAMPLED
                reason = f"prefilter:{prefilter.tag_summary}"
            else:
                decision = DECISION_PENDING
                reason = f"pending_llm;prefilter:{prefilter.tag_summary}"
                pending = True
                processing_status = "pending"

            cur = conn.execute(
                """
                INSERT INTO event_log (source, raw_title, raw_payload, llm_json, decision, reason, created_at, processing_status)
                VALUES (?, ?, ?, NULL, ?, ?, ?, ?)
                """,
                (
                    deal.source,
                    deal.title[:512],
                    deal.raw_payload,
                    decision,
                    reason[:2048],
                    timestamp,
                    processing_status,
                ),
            )
            event_id = int(cur.lastrowid)
            watch_result: dict[str, Any] | None = None
            if (
                watch_direct
                and not pending
                and decision in {DECISION_DROPPED_GATE, DECISION_SAMPLED}
            ):
                from app.watches import handle_webhook_watch_alerts

                wd = dict(watch_direct)
                wd.pop("conn", None)
                wd["event_id"] = int(event_id)
                wd.setdefault("now", timestamp)
                watch_result = handle_webhook_watch_alerts(db_path, conn=conn, **wd)
            conn.execute("COMMIT")
            return IngestOutcome(event_id, decision, reason, False, pending, watch_result)
        except Exception:
            _rollback_quietly(conn)
            raise


def get_event_row(db_path: str | Path, event_id: int) -> dict[str, Any] | None:
    with closing(connect(db_path)) as conn:
        row = conn.execute("SELECT * FROM event_log WHERE id = ?", (int(event_id),)).fetchone()
    return dict(row) if row is not None else None


def claim_pending_event(db_path: str | Path, event_id: int) -> dict[str, Any] | None:
    """Atomically move pending -> processing. Returns the row, or None if not claimable."""
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "UPDATE event_log SET processing_status = 'processing' WHERE id = ? AND processing_status = 'pending'",
                (int(event_id),),
            )
            if not cur.rowcount:
                conn.execute("COMMIT")
                return None
            row = conn.execute("SELECT * FROM event_log WHERE id = ?", (int(event_id),)).fetchone()
            conn.execute("COMMIT")
            return dict(row) if row is not None else None
        except Exception:
            _rollback_quietly(conn)
            raise


def reset_processing_events(db_path: str | Path) -> int:
    """Startup recovery: interrupted 'processing' rows go back to pending."""
    with closing(connect(db_path)) as conn:
        cur = conn.execute(
            "UPDATE event_log SET processing_status = 'pending' WHERE processing_status = 'processing'"
        )
        return int(cur.rowcount or 0)


def fetch_pending_event_ids(
    db_path: str | Path, limit: int | None = None, *, after_id: int = 0
) -> list[int]:
    """Return pending event IDs; default limit=None returns ALL pending IDs after after_id."""
    with closing(connect(db_path)) as conn:
        if limit is None:
            rows = conn.execute(
                "SELECT id FROM event_log WHERE processing_status = 'pending' AND id > ? ORDER BY id ASC",
                (int(after_id),),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT id FROM event_log WHERE processing_status = 'pending' AND id > ? ORDER BY id ASC LIMIT ?",
                (int(after_id), max(0, int(limit))),
            ).fetchall()
    return [int(r["id"]) for r in rows]


def update_event_result(
    db_path: str | Path,
    event_id: int,
    *,
    decision: str,
    reason: str,
    now: int,
    llm_json: str | None = None,
    llm_model: str | None = None,
    prompt_version: str | None = None,
    calc_version: str | None = None,
    cache_hit: bool = False,
) -> None:
    """Finalize a pending event without any notification work."""
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                UPDATE event_log
                SET decision = ?, reason = ?,
                    llm_json = COALESCE(?, llm_json),
                    llm_model = COALESCE(?, llm_model),
                    prompt_version = COALESCE(?, prompt_version),
                    calc_version = COALESCE(?, calc_version),
                    processing_status = 'done', processed_at = ?, cache_hit = ?
                WHERE id = ?
                """,
                (
                    decision,
                    (reason or "")[:2048],
                    llm_json,
                    llm_model,
                    prompt_version,
                    calc_version,
                    int(now),
                    1 if cache_hit else 0,
                    int(event_id),
                ),
            )
            conn.execute("COMMIT")
        except Exception:
            _rollback_quietly(conn)
            raise


# ---------------------------------------------------------------------------
# Dynamic global blocklist
# ---------------------------------------------------------------------------
def list_dynamic_blocklist(db_path: str | Path) -> list[str]:
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            "SELECT keyword FROM dynamic_blocklist ORDER BY created_at ASC, keyword ASC"
        ).fetchall()
    return [str(row["keyword"]) for row in rows]


def add_dynamic_block(db_path: str | Path, keyword: str, now: int | None = None) -> bool:
    kw = (keyword or "").strip()
    if not kw:
        return False
    timestamp = int(time.time() if now is None else now)
    with closing(connect(db_path)) as conn:
        cur = conn.execute(
            "INSERT OR IGNORE INTO dynamic_blocklist (keyword, created_at) VALUES (?, ?)",
            (kw, timestamp),
        )
        return bool(cur.rowcount)


def remove_dynamic_block(db_path: str | Path, keyword: str) -> bool:
    kw = (keyword or "").strip()
    if not kw:
        return False
    with closing(connect(db_path)) as conn:
        cur = conn.execute("DELETE FROM dynamic_blocklist WHERE keyword = ?", (kw,))
        if cur.rowcount:
            return True
        cur = conn.execute("DELETE FROM dynamic_blocklist WHERE lower(keyword) = lower(?)", (kw,))
        return bool(cur.rowcount)


def find_dynamic_block_keyword(db_path: str | Path, title: str, summary: str) -> str:
    keywords = list_dynamic_blocklist(db_path)
    if not keywords:
        return ""
    return find_dynamic_block(title, summary, keywords)


# ---------------------------------------------------------------------------
# LLM daily usage / circuit breaker
# ---------------------------------------------------------------------------
def _reserve_llm_call_conn(
    conn: sqlite3.Connection,
    day: str,
    cap: int,
    timestamp: int,
    *,
    mark_global_notified: bool = True,
) -> tuple[bool, int, int, bool]:
    """Connection-scoped quota reserve used by both public API and atomic radar quota.

    Caller owns the transaction; never opens a second connection. When
    ``mark_global_notified`` is false (radar combined quota), local exhaustion never
    mutates the global one-time ``llm_usage.notified`` flag.
    """
    cap = int(cap)
    row = conn.execute("SELECT calls, notified FROM llm_usage WHERE day = ?", (day,)).fetchone()
    calls = int(row["calls"]) if row is not None else 0
    notified = int(row["notified"]) if row is not None else 0
    if calls >= cap:
        first_hit = False
        if mark_global_notified and not notified:
            conn.execute(
                """
                INSERT INTO llm_usage (day, calls, notified, updated_at) VALUES (?, ?, 1, ?)
                ON CONFLICT(day) DO UPDATE SET notified = 1, updated_at = excluded.updated_at
                """,
                (day, calls, int(timestamp)),
            )
            first_hit = True
        return False, calls, cap, first_hit
    calls += 1
    conn.execute(
        """
        INSERT INTO llm_usage (day, calls, notified, updated_at) VALUES (?, ?, 0, ?)
        ON CONFLICT(day) DO UPDATE SET calls = excluded.calls, updated_at = excluded.updated_at
        """,
        (day, calls, int(timestamp)),
    )
    if cap > 0 and calls == cap:
        # v1.1.24: first successful reservation that reaches a positive daily cap,
        # recorded once in the same transaction. INSERT OR IGNORE preserves the
        # first timestamp/cap; rollback of this transaction removes the marker too.
        conn.execute(
            "INSERT OR IGNORE INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at) "
            "VALUES (?, ?, ?)",
            (f"ops_cap:{day}", float(cap), int(timestamp)),
        )
    return True, calls, cap, False


def reserve_llm_call(
    db_path: str | Path, day: str, cap: int, now: int | None = None
) -> tuple[bool, int, int, bool]:
    """Persistently count calls per Beijing day.

    Returns (allowed, used, cap, first_cap_hit). ``first_cap_hit`` is True once
    per day when the cap is first reached (so the TG alert is sent only once).
    """
    timestamp = int(time.time() if now is None else now)
    cap = int(cap)
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            result = _reserve_llm_call_conn(
                conn, day, cap, timestamp, mark_global_notified=True
            )
            conn.execute("COMMIT")
            return result
        except Exception:
            _rollback_quietly(conn)
            raise


def _beijing_day_str(ts: int | float) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(int(ts) + 8 * 3600))


def get_llm_usage(db_path: str | Path, day: str) -> dict[str, int]:
    with closing(connect(db_path)) as conn:
        row = conn.execute(
            "SELECT calls, notified FROM llm_usage WHERE day = ?", (day,)
        ).fetchone()
    if row is None:
        return {"calls": 0, "notified": 0}
    return {"calls": int(row["calls"]), "notified": int(row["notified"])}


# ---------------------------------------------------------------------------
# LLM parse cache (exact title + summary reuse)
# ---------------------------------------------------------------------------
def get_parse_cache(db_path: str | Path, text_key: str) -> dict[str, Any] | None:
    if not text_key:
        return None
    with closing(connect(db_path)) as conn:
        row = conn.execute(
            "SELECT * FROM parse_cache WHERE text_key = ?", (text_key,)
        ).fetchone()
        if row is None:
            return None
        conn.execute(
            "UPDATE parse_cache SET hit_count = hit_count + 1 WHERE text_key = ?", (text_key,)
        )
    return dict(row)


def put_parse_cache(
    db_path: str | Path,
    text_key: str,
    *,
    llm_json: str,
    llm_model: str | None,
    prompt_version: str | None,
    now: int,
    calc_version: str | None = None,
) -> None:
    if not text_key or not llm_json:
        return
    with closing(connect(db_path)) as conn:
        conn.execute(
            """
            INSERT INTO parse_cache (text_key, llm_json, llm_model, prompt_version, calc_version, created_at, updated_at, hit_count)
            VALUES (?, ?, ?, ?, ?, ?, ?, 0)
            ON CONFLICT(text_key) DO UPDATE SET
                llm_json = excluded.llm_json,
                llm_model = excluded.llm_model,
                prompt_version = excluded.prompt_version,
                calc_version = excluded.calc_version,
                updated_at = excluded.updated_at
            """,
            (text_key, llm_json, llm_model, prompt_version, calc_version, int(now), int(now)),
        )


# ---------------------------------------------------------------------------
# Expiring notification queue + atomic delivery placeholders
# ---------------------------------------------------------------------------
def enqueue_notification(
    db_path: str | Path,
    *,
    event_id: int,
    chat_id: int,
    html_text: str,
    reply_markup_json: str | None,
    now: int | None = None,
    expires_at: int | None = None,
    ttl_seconds: int = 7200,
    kind: str | None = None,
    dedup_key: str | None = None,
    unit_price: float | None = None,
    card_id: str | None = None,
) -> int:
    timestamp = int(time.time() if now is None else now)
    expiry = int(expires_at if expires_at is not None else timestamp + int(ttl_seconds))
    with closing(connect(db_path)) as conn:
        cur = conn.execute(
            """
            INSERT INTO notify_queue (
                event_id, chat_id, html_text, reply_markup_json, status,
                retry_count, next_retry_at, expires_at, created_at,
                kind, dedup_key, unit_price, card_id
            ) VALUES (?, ?, ?, ?, 'pending', 0, NULL, ?, ?, ?, ?, ?, ?)
            """,
            (
                int(event_id),
                int(chat_id),
                html_text,
                reply_markup_json,
                expiry,
                timestamp,
                kind,
                dedup_key,
                unit_price,
                card_id,
            ),
        )
        return int(cur.lastrowid)


def _cooldown_allowed_row(
    key: str, row: sqlite3.Row | None, price: float | None, now: int
) -> bool:
    """12h delivery cooldown; deal keys allow >=5% price drop, spec keys never do."""
    if row is None:
        return True
    elapsed = int(now) - int(row["last_pushed_at"])
    if elapsed >= 12 * 3600:
        return True
    if key.startswith(COOLDOWN_SPEC_PREFIXES):
        return False
    last_price = row["last_unit_price"]
    if price is None or last_price is None or float(last_price) <= 0:
        return False
    return float(price) <= float(last_price) * 0.95 + 1e-9


def _enqueue_tx(
    conn: sqlite3.Connection,
    *,
    event_id: int,
    chat_id: int,
    html_text: str,
    reply_markup_json: str | None,
    kind: str | None,
    dedup_key: str | None,
    unit_price: float | None,
    now: int,
    ttl_seconds: int,
    card_id: str | None = None,
) -> tuple[str, int | None]:
    """Inside an open transaction: cooldown check + pending placeholder + queue insert/update."""
    expiry = int(now) + int(ttl_seconds)
    if dedup_key:
        cooldown_row = conn.execute(
            "SELECT last_unit_price, last_pushed_at FROM alert_dedup WHERE dedup_key = ?",
            (dedup_key,),
        ).fetchone()
        if not _cooldown_allowed_row(dedup_key, cooldown_row, unit_price, now):
            return "cooldown", None

        pending = conn.execute(
            """
            SELECT p.dedup_key, p.unit_price AS pending_price, p.queue_id, p.expires_at AS pending_expires,
                   q.status AS queue_status, q.expires_at AS queue_expires
            FROM alert_pending p
            LEFT JOIN notify_queue q ON q.id = p.queue_id
            WHERE p.dedup_key = ?
            """,
            (dedup_key,),
        ).fetchone()
        if pending is not None:
            queue_active = (
                pending["queue_id"] is not None
                and pending["queue_status"] in ("pending", "sending")
                and int(pending["queue_expires"] or 0) > int(now)
            )
            if queue_active:
                qid = int(pending["queue_id"])
                old_price = pending["pending_price"]
                if pending["queue_status"] == "pending" and (
                    unit_price is not None
                    and old_price is not None
                    and float(unit_price) < float(old_price) - 1e-9
                ):
                    cur = conn.execute(
                        """
                        UPDATE notify_queue
                        SET event_id = ?, html_text = ?, reply_markup_json = ?,
                            kind = COALESCE(?, kind), unit_price = ?, expires_at = ?,
                            card_id = COALESCE(?, card_id),
                            version = COALESCE(version, 1) + 1,
                            retry_count = 0, next_retry_at = NULL, last_error = NULL
                        WHERE id = ? AND status = 'pending'
                        """,
                        (
                            int(event_id), html_text, reply_markup_json, kind,
                            float(unit_price), expiry, card_id, qid,
                        ),
                    )
                    if cur.rowcount:
                        conn.execute(
                            """
                            UPDATE alert_pending SET unit_price = ?, expires_at = ?, event_id = ?
                            WHERE dedup_key = ?
                            """,
                            (float(unit_price), expiry, int(event_id), dedup_key),
                        )
                        return "updated_lower", qid
                    return "pending_kept", qid
                return "pending_kept", qid
                return "pending_kept", qid
            # Stale placeholder: release it and enqueue a fresh notification.
            conn.execute("DELETE FROM alert_pending WHERE dedup_key = ?", (dedup_key,))

    cur = conn.execute(
        """
        INSERT INTO notify_queue (
            event_id, chat_id, html_text, reply_markup_json, status,
            retry_count, next_retry_at, expires_at, created_at,
            kind, dedup_key, unit_price, card_id
        ) VALUES (?, ?, ?, ?, 'pending', 0, NULL, ?, ?, ?, ?, ?, ?)
        """,
        (
            int(event_id),
            int(chat_id),
            html_text,
            reply_markup_json,
            expiry,
            int(now),
            kind,
            dedup_key,
            unit_price,
            card_id,
        ),
    )
    qid = int(cur.lastrowid)
    if dedup_key:
        conn.execute(
            """
            INSERT INTO alert_pending (dedup_key, unit_price, queue_id, event_id, created_at, expires_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(dedup_key) DO UPDATE SET
                unit_price = excluded.unit_price,
                queue_id = excluded.queue_id,
                event_id = excluded.event_id,
                created_at = excluded.created_at,
                expires_at = excluded.expires_at
            """,
            (dedup_key, unit_price, qid, int(event_id), int(now), expiry),
        )
    return "enqueued", qid


def _cooldown_brand_key(value: Any) -> str:
    """Normalize brand for near-price cooldown using verified aliases only."""
    raw = str(value or "").strip()
    if not raw:
        return ""
    try:
        from app.benchmark import _norm_brand_key
        from app.prefilter import UNKNOWN_BRAND_VALUES, normalize_field_text
    except Exception:
        return ""
    raw_norm = normalize_field_text(raw)
    raw_cf = unicodedata.normalize("NFKC", raw).casefold().strip()
    if raw_cf in UNKNOWN_BRAND_VALUES or raw_norm in UNKNOWN_BRAND_VALUES:
        return ""
    if not raw_norm:
        return ""
    key = str(_norm_brand_key(raw) or "").strip()
    if not key:
        return ""
    key_norm = normalize_field_text(key)
    key_low = unicodedata.normalize("NFKC", key).casefold().strip()
    if key_norm in UNKNOWN_BRAND_VALUES or key_low in UNKNOWN_BRAND_VALUES:
        return ""
    return key_norm


def _cooldown_positive_price(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(number) or number <= 0:
        return None
    return number


def _cooldown_tissue_size(value: Any) -> str | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        from app.calculator import normalize_tissue_size
    except Exception:
        return None
    try:
        return normalize_tissue_size(value)
    except Exception:
        return None


def check_brand_deal_cooldown(
    db_path: str | Path | None = None,
    *,
    conn: sqlite3.Connection | None = None,
    now: int | None = None,
    minutes: int = 0,
    owner_chat_id: int | None = None,
    chat_id: int | None = None,
    owner: int | None = None,
    kind: str | None = None,
    category: Any = None,
    brand: Any = None,
    standard_unit_label: Any = None,
    unit_label: Any = None,
    effective_unit_price: Any = None,
    unit_price: Any = None,
    price: Any = None,
    order_total_known: Any = True,
    ledger_eligible: Any = True,
    display_only: Any = False,
    calc_ok: Any = True,
    tissue_size: Any = None,
    same_item_key: str | None = None,
    dedup_key: str | None = None,
    current_dedup_key: str | None = None,
    item_match_key: str | None = None,
    exclude_event_id: int | None = None,
) -> bool:
    """Return True to allow, False to suppress via same-brand near-price layer.

    Only owner private primary ``hot``/``normal``/``price_drop`` tasks with a
    complete comparable standard unit price participate. Uses only SELECTs;
    when ``conn`` is supplied it neither opens a connection nor starts/commits
    a transaction. No schema/index changes.
    """
    try:
        cooldown_minutes = int(minutes)
    except (TypeError, ValueError, OverflowError):
        return True
    if cooldown_minutes <= 0:
        return True
    current_kind = str(kind or "").strip().lower()
    if current_kind not in {"hot", "normal", "price_drop"}:
        return True
    if not bool(calc_ok) or not bool(order_total_known) or not bool(ledger_eligible) or bool(display_only):
        return True
    current_owner = (
        owner_chat_id if owner_chat_id is not None
        else (chat_id if chat_id is not None else owner)
    )
    if current_owner is None:
        return True
    try:
        owner_id = int(current_owner)
    except (TypeError, ValueError, OverflowError):
        return True
    current_category = str(category or "").strip()
    current_unit = str(
        standard_unit_label if standard_unit_label is not None else unit_label or ""
    ).strip()
    if not current_category or not current_unit:
        return True
    current_brand_key = _cooldown_brand_key(brand)
    if not current_brand_key:
        return True
    current_price_value = (
        effective_unit_price if effective_unit_price is not None
        else (unit_price if unit_price is not None else price)
    )
    current_price = _cooldown_positive_price(current_price_value)
    if current_price is None:
        return True
    current_tissue = _cooldown_tissue_size(tissue_size)
    current_key = str(
        same_item_key or dedup_key or current_dedup_key or ""
    ).strip()
    current_item_key = str(item_match_key or "").strip()
    current_ts = int(time.time() if now is None else now)

    def _run(cx: sqlite3.Connection) -> bool:
        exclude_sql = ""
        exclude_params: list[Any] = []
        if exclude_event_id is not None:
            exclude_sql = " AND (q.event_id IS NULL OR q.event_id != ?)"
            exclude_params.append(int(exclude_event_id))

        # 1) Already-proven same-item price drop protects against the brand layer.
        same_window = max(12 * 3600, cooldown_minutes * 60)
        same_cutoff = current_ts - same_window
        if current_key or current_item_key:
            same_sql = f"""
                SELECT q.id AS queue_id, q.dedup_key, q.sent_at, q.created_at AS q_created_at,
                       c.card_id, c.category, c.brand, c.standard_unit_label,
                       c.effective_unit_price, c.order_total_known, c.tissue_size,
                       c.item_match_key, COALESCE(q.sent_at, q.created_at) AS delivered_at
                FROM notify_queue q
                JOIN card_snapshots c ON c.card_id = q.card_id
                WHERE q.parent_queue_id IS NULL
                  AND q.chat_id = ?
                  AND q.kind IN ('hot', 'normal', 'price_drop')
                  AND q.status = 'sent'
                  AND c.card_kind = 'deal'
                  AND c.order_total_known = 1
                  AND c.effective_unit_price > 0
                  AND c.category = ?
                  AND c.standard_unit_label = ?
                  AND NOT (c.standard_unit_label = '元/卷')
                  AND NOT EXISTS (
                    SELECT 1 FROM deal_feedback f
                    WHERE f.card_id = q.card_id AND f.feedback_type = 'wrong_calc'
                  )
                  AND COALESCE(q.sent_at, q.created_at) > ?
                  {exclude_sql}
                  AND (
                    (? <> '' AND q.dedup_key = ?)
                    OR (? <> '' AND c.item_match_key = ?)
                  )
                ORDER BY COALESCE(q.sent_at, q.created_at) DESC, q.id DESC
            """
            same_params = (
                owner_id,
                current_category,
                current_unit,
                same_cutoff,
                *exclude_params,
                current_key,
                current_key,
                current_item_key,
                current_item_key,
            )
            for row in cx.execute(same_sql, same_params).fetchall():
                prev = _cooldown_positive_price(row["effective_unit_price"])
                if prev is None:
                    continue
                hist_tissue = _cooldown_tissue_size(row["tissue_size"])
                if current_tissue and hist_tissue and current_tissue != hist_tissue:
                    continue
                if current_price <= prev * 0.95 + 1e-9:
                    return True
                break

        # 2) Same-category/brand/unit near-price window across valid primary rows.
        brand_cutoff = current_ts - cooldown_minutes * 60
        brand_sql = f"""
            SELECT q.id AS queue_id, q.event_id, q.kind, q.status, q.dedup_key,
                   q.created_at AS q_created_at, q.sent_at, q.expires_at,
                   c.card_id, c.brand, c.category, c.standard_unit_label,
                   c.effective_unit_price, c.order_total_known, c.tissue_size,
                   c.created_at AS c_created_at, c.item_match_key
            FROM notify_queue q
            JOIN card_snapshots c ON c.card_id = q.card_id
            WHERE q.parent_queue_id IS NULL
              AND q.chat_id = ?
              AND q.kind IN ('hot', 'normal', 'price_drop')
              AND c.category = ?
              AND c.standard_unit_label = ?
              AND c.card_kind = 'deal'
              AND c.order_total_known = 1
              AND c.effective_unit_price > 0
              AND NOT (c.standard_unit_label = '元/卷')
              AND NOT EXISTS (
                SELECT 1 FROM deal_feedback f
                WHERE f.card_id = q.card_id AND f.feedback_type = 'wrong_calc'
              )
              AND (
                (q.status = 'sent' AND COALESCE(q.sent_at, q.created_at) > ?)
                OR (
                  q.status IN ('pending', 'sending')
                  AND q.expires_at > ?
                  AND CASE
                        WHEN q.created_at > COALESCE(c.created_at, q.created_at)
                        THEN q.created_at
                        ELSE COALESCE(c.created_at, q.created_at)
                      END > ?
                )
              )
              {exclude_sql}
        """
        brand_params = (
            owner_id,
            current_category,
            current_unit,
            brand_cutoff,
            current_ts,
            brand_cutoff,
            *exclude_params,
        )
        for row in cx.execute(brand_sql, brand_params).fetchall():
            if (
                current_key
                and str(row["status"] or "") == "pending"
                and str(row["dedup_key"] or "") == current_key
            ):
                # Same-key pending row is handled by the existing _enqueue_tx
                # updated_lower/pending_kept path; never exempt sending.
                continue
            hist_brand_key = _cooldown_brand_key(row["brand"])
            if not hist_brand_key or hist_brand_key != current_brand_key:
                continue
            hist_tissue = _cooldown_tissue_size(row["tissue_size"])
            if current_tissue and hist_tissue and current_tissue != hist_tissue:
                continue
            prev = _cooldown_positive_price(row["effective_unit_price"])
            if prev is None:
                continue
            if prev * 0.95 + 1e-9 < current_price < prev * 1.05 - 1e-9:
                return False
        return True

    if conn is not None:
        return _run(conn)
    if db_path is None:
        return True
    with closing(connect(db_path)) as cx:
        return _run(cx)


CARD_SNAPSHOT_COLUMNS: tuple[str, ...] = (
    "card_id", "event_id", "price_history_id", "chat_id", "message_id", "tier", "card_kind",
    "product_name", "brand", "category", "series_or_product", "platform", "spec_summary",
    "price_scope", "rebate_scope", "price_already_after_rebate", "unit_spec_value",
    "unit_spec_unit", "packs_per_item", "buy_quantity", "units_per_order",
    "order_total_known", "can_oneclick_buy", "cash_total_cents", "rebate_cash_cents",
    "effective_total_cents", "cash_unit_price", "effective_unit_price", "total_standard_units",
    "standard_unit_label", "rebate_desc", "rebate_points_text", "tissue_size", "tissue_layers",
    "partial_unit_price", "partial_unit_suffix", "partial_spec_text", "source", "source_url",
    "buy_url", "post_id", "main_image_url", "detail_image_url", "buy_steps_json", "how_to_buy",
    "taokouling", "region_text", "region_warning", "history_low", "classification_reasons",
    "risk_flags_json", "comparison_source", "cold_baseline_unit", "cohort_days",
    "cohort_median_unit", "size_missing_warning",
    "personal_compare_json", "memory_compare_json", "item_match_key", "media_role", "how_open",
    "is_photo", "created_at", "updated_at",
)


def _insert_card_snapshot_tx(conn: sqlite3.Connection, data: dict[str, Any]) -> None:
    values: dict[str, Any] = {
        "card_kind": "deal",
        "order_total_known": 0,
        "can_oneclick_buy": 0,
        "price_already_after_rebate": 0,
        "region_warning": 0,
        "media_role": "product",
        "how_open": 1,
        "is_photo": 0,
    }
    values.update({k: v for k, v in data.items() if k in CARD_SNAPSHOT_COLUMNS})
    if not values.get("card_id"):
        raise ValueError("card snapshot requires card_id")
    columns = ", ".join(CARD_SNAPSHOT_COLUMNS)
    placeholders = ", ".join("?" for _ in CARD_SNAPSHOT_COLUMNS)
    conn.execute(
        f"INSERT OR IGNORE INTO card_snapshots ({columns}) VALUES ({placeholders})",
        tuple(values.get(col) for col in CARD_SNAPSHOT_COLUMNS),
    )


def _sync_broadcast_rows_tx(
    conn: sqlite3.Connection,
    *,
    parent_queue_id: int,
    event_id: int,
    card_id: str,
    broadcasts: list[dict[str, Any]] | None,
    now: int,
) -> list[int]:
    """Insert/replace/cancel unsent broadcast rows linked to the private primary queue item."""
    wanted: dict[int, dict[str, Any]] = {}
    for bcast in broadcasts or []:
        try:
            bcast_chat = int(bcast["chat_id"])
        except (KeyError, TypeError, ValueError):
            continue
        if not bcast_chat or bcast_chat in wanted:
            continue
        wanted[bcast_chat] = bcast
    existing = conn.execute(
        """
        SELECT id, chat_id, status FROM notify_queue
        WHERE parent_queue_id = ? AND kind LIKE 'broadcast:%'
        ORDER BY id ASC
        """,
        (int(parent_queue_id),),
    ).fetchall()
    active_by_chat: dict[int, dict[str, Any]] = {}
    for row in existing:
        if row["status"] in ("pending", "sending"):
            active_by_chat[int(row["chat_id"])] = dict(row)
    queue_ids: list[int] = []
    now_ts = int(now)
    for bcast_chat, bcast in wanted.items():
        b_ttl = int(bcast.get("ttl_seconds") or 7200)
        expiry = now_ts + b_ttl
        html_text = str(bcast.get("html_text") or "")
        markup = bcast.get("reply_markup_json")
        kind = str(bcast.get("kind") or "broadcast")
        active = active_by_chat.get(bcast_chat)
        if active is not None and active["status"] == "pending":
            # Replace the still-pending old group card with the latest quote version.
            conn.execute(
                """
                UPDATE notify_queue
                SET event_id = ?, card_id = ?, kind = ?, html_text = ?, reply_markup_json = ?,
                    expires_at = ?, version = COALESCE(version, 1) + 1,
                    retry_count = 0, next_retry_at = NULL, claimed_at = NULL, last_error = NULL
                WHERE id = ? AND status = 'pending'
                """,
                (
                    int(event_id), str(card_id), kind, html_text, markup,
                    expiry, int(active["id"]),
                ),
            )
            queue_ids.append(int(active["id"]))
        elif active is not None and active["status"] == "sending":
            # In-flight sends are never overwritten; keep the old task untouched.
            continue
        else:
            cur = conn.execute(
                """
                INSERT INTO notify_queue (
                    event_id, chat_id, html_text, reply_markup_json, status,
                    retry_count, next_retry_at, expires_at, created_at,
                    kind, dedup_key, unit_price, card_id, version, parent_queue_id
                ) VALUES (?, ?, ?, ?, 'pending', 0, NULL, ?, ?, ?, NULL, NULL, ?, 1, ?)
                """,
                (
                    int(event_id), bcast_chat, html_text, markup, expiry, now_ts,
                    kind, str(card_id), int(parent_queue_id),
                ),
            )
            queue_ids.append(int(cur.lastrowid))
    for row in existing:
        if row["status"] == "pending" and int(row["chat_id"]) not in wanted:
            conn.execute(
                """
                UPDATE notify_queue
                SET status = 'cancelled', claimed_at = NULL, next_retry_at = NULL,
                    last_error = 'broadcast_target_removed'
                WHERE id = ? AND status = 'pending'
                """,
                (int(row["id"]),),
            )
    return queue_ids


def _parse_wecom_meta_json(reply_markup_json: Any) -> dict[str, Any] | None:
    raw = reply_markup_json
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError):
            return None
    if not isinstance(raw, dict):
        return None
    meta = raw.get("wecom")
    if not isinstance(meta, dict):
        return None
    try:
        from app.wecom import validate_wecom_meta
    except Exception:
        return None
    return validate_wecom_meta(meta)


def _intersect_wecom_users(old_users: Any, new_users: Any) -> list[str]:
    new_keys = {
        str(u).casefold() for u in (new_users or ()) if isinstance(u, str) and u
    }
    out: list[str] = []
    seen: set[str] = set()
    for raw in list(old_users or ()):
        if not isinstance(raw, str) or not raw:
            continue
        key = raw.casefold()
        if key in new_keys and key not in seen:
            seen.add(key)
            out.append(raw)
    return out


def _sync_wecom_row_tx(
    conn: sqlite3.Connection,
    *,
    parent_queue_id: int,
    event_id: int,
    card_id: str | None,
    wecom_notification: dict[str, Any] | None,
    unit_price: float | None,
    source_article_id: str | None,
    now: int,
    ttl_seconds: int = 7200,
    cancel_reason: str | None = None,
) -> tuple[int | None, int | None]:
    """Insert/replace/cancel the unsent WeCom child of a TG primary queue item.

    Returns the exact committed (queue_id, queue_version) on successful
    enqueued/updated_lower paths; every cancel/skip/in-flight/terminal/invalid path
    returns (None, None). Incoming outer markup is re-validated: only wecom meta and
    a valid _poster_spec survive; unknown outer keys and stale decision markers are
    discarded. Updates always replace old spec/decision/hosted image data with the
    fresh verified original notification.
    """
    if not isinstance(wecom_notification, dict):
        wecom_notification = None
    existing = conn.execute(
        """
        SELECT id, status, kind, chat_id, reply_markup_json, version
        FROM notify_queue
        WHERE parent_queue_id = ? AND kind LIKE 'wecom:%'
        ORDER BY id ASC
        """,
        (int(parent_queue_id),),
    ).fetchall()
    pending_rows = [row for row in existing if row["status"] == "pending"]
    sending_rows = [row for row in existing if row["status"] == "sending"]
    # Never overwrite an in-flight send, and never duplicate an already terminal child.
    if sending_rows:
        return (None, None)
    if existing and not pending_rows:
        return (None, None)
    if len(pending_rows) > 1:
        for extra in pending_rows[1:]:
            conn.execute(
                """
                UPDATE notify_queue
                SET status = 'cancelled', claimed_at = NULL, next_retry_at = NULL,
                    last_error = 'wecom_duplicate'
                WHERE id = ? AND status = 'pending'
                """,
                (int(extra["id"]),),
            )

    def _sanitize_markup(value: Any) -> str | None:
        try:
            from app.wecom import sanitize_wecom_queue_markup

            return sanitize_wecom_queue_markup(value)
        except Exception:
            return None

    def _cancel_pending(active_id: int, reason: str) -> tuple[int | None, int | None]:
        conn.execute(
            """
            UPDATE notify_queue
            SET status = 'cancelled', claimed_at = NULL, next_retry_at = NULL,
                last_error = ?
            WHERE id = ? AND status = 'pending'
            """,
            (reason, int(active_id)),
        )
        return (None, None)

    reason = str(cancel_reason or "wecom_unavailable")[:80]
    if pending_rows:
        active = pending_rows[0]
        active_id = int(active["id"])
        if wecom_notification is None:
            return _cancel_pending(active_id, reason)
        kind = str(wecom_notification.get("kind") or "")
        if kind not in WECOM_PRODUCT_QUEUE_KINDS:
            return _cancel_pending(active_id, "wecom_invalid_payload")
        clean_markup = _sanitize_markup(wecom_notification.get("reply_markup_json"))
        if clean_markup is None:
            return _cancel_pending(active_id, "wecom_invalid_payload")
        new_meta = _parse_wecom_meta_json(clean_markup)
        if new_meta is None:
            return _cancel_pending(active_id, "wecom_invalid_payload")
        old_meta = _parse_wecom_meta_json(active["reply_markup_json"])
        if old_meta is None:
            return _cancel_pending(active_id, "wecom_invalid_payload")
        if str(old_meta.get("binding") or "") != str(new_meta.get("binding") or ""):
            return _cancel_pending(active_id, "wecom_binding_changed")
        intersection = _intersect_wecom_users(
            old_meta.get("to_users"), new_meta.get("to_users")
        )
        if not intersection:
            return _cancel_pending(active_id, "wecom_recipients_removed")
        try:
            from app.wecom import build_wecom_queue_markup, parse_wecom_queue_envelope

            envelope = parse_wecom_queue_envelope(clean_markup)
            if envelope is None:
                return _cancel_pending(active_id, "wecom_invalid_payload")
            merged_meta = dict(new_meta)
            merged_meta["to_users"] = intersection
            markup = build_wecom_queue_markup(
                merged_meta, spec=envelope.get("spec"), decided=False
            )
        except Exception:
            return _cancel_pending(active_id, "wecom_invalid_payload")
        expiry = int(now) + int(ttl_seconds)
        cur = conn.execute(
            """
            UPDATE notify_queue
            SET event_id = ?, card_id = ?, kind = ?, html_text = ?, reply_markup_json = ?,
                unit_price = ?, expires_at = ?, version = COALESCE(version, 1) + 1,
                retry_count = 0, next_retry_at = NULL, claimed_at = NULL, last_error = NULL,
                source_article_id = ?
            WHERE id = ? AND status = 'pending'
            """,
            (
                int(event_id), card_id, kind,
                str(wecom_notification.get("html_text") or ""), markup,
                unit_price, expiry,
                source_article_id, active_id,
            ),
        )
        if not cur.rowcount:
            return (None, None)
        row = conn.execute(
            "SELECT COALESCE(version, 1) AS v FROM notify_queue WHERE id = ?",
            (active_id,),
        ).fetchone()
        version = int(row["v"] or 1) if row is not None else None
        return (active_id, version)

    if wecom_notification is None:
        return (None, None)
    kind = str(wecom_notification.get("kind") or "")
    if kind not in WECOM_PRODUCT_QUEUE_KINDS:
        return (None, None)
    clean_markup = _sanitize_markup(wecom_notification.get("reply_markup_json"))
    if clean_markup is None:
        return (None, None)
    new_meta = _parse_wecom_meta_json(clean_markup)
    if new_meta is None:
        return (None, None)
    expiry = int(now) + int(ttl_seconds)
    cur = conn.execute(
        """
        INSERT INTO notify_queue (
            event_id, chat_id, html_text, reply_markup_json, status,
            retry_count, next_retry_at, expires_at, created_at,
            kind, dedup_key, unit_price, card_id, version, parent_queue_id,
            watch_id, watch_version, source, source_article_id
        ) VALUES (?, 0, ?, ?, 'pending', 0, NULL, ?, ?, ?, NULL, ?, ?, 1, ?,
                  NULL, NULL, NULL, ?)
        """,
        (
            int(event_id),
            str(wecom_notification.get("html_text") or ""),
            clean_markup,
            expiry,
            int(now),
            kind,
            unit_price,
            card_id,
            int(parent_queue_id),
            source_article_id,
        ),
    )
    if cur.lastrowid is None:
        return (None, None)
    qid = int(cur.lastrowid)
    row = conn.execute(
        "SELECT COALESCE(version, 1) AS v FROM notify_queue WHERE id = ?",
        (qid,),
    ).fetchone()
    version = int(row["v"] or 1) if row is not None else 1
    return (qid, version)

def commit_event_outcome(
    db_path: str | Path,
    *,
    event_id: int,
    decision: str,
    reason: str,
    now: int,
    notification: dict[str, Any] | None = None,
    broadcast_notifications: list[dict[str, Any]] | None = None,
    wecom_notification: dict[str, Any] | None = None,
    wecom_cancel_reason: str | None = None,
    card_snapshot: dict[str, Any] | None = None,
    llm_json: str | None = None,
    llm_model: str | None = None,
    prompt_version: str | None = None,
    calc_version: str | None = None,
    cache_hit: bool = False,
    persist_side_effects: dict[str, Any] | None = None,
    watch_seen_for_deal: dict[str, Any] | None = None,
    watch_direct: dict[str, Any] | None = None,
    below_lower_bound: bool = False,
    blb_public_enabled: bool = False,
    blb_public_cap: int = 3,
    brand_deal_cooldown_minutes: int = 0,
    clock: Any = None,
) -> dict[str, Any]:
    """ONE short BEGIN IMMEDIATE transaction for the whole event finalization.

    Includes: price_history + price_memory_observation (via persist_analysis_side_effects
    with a shared connection and raise_on_error=True), watch seen / direct watch enqueue,
    card snapshot, pending placeholder, queue insert/update and event_log='done'. Any
    failure rolls back every write so recovery/replay stays exactly-once.

    Cooldown is NOT written here: alert_dedup deal:/spec: rows are written only when
    the dispatcher confirms actual delivery (mark_notification_sent).
    """
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            final_reason = reason or ""
            queue_status: str | None = None
            queue_id: int | None = None
            broadcast_queue_ids: list[int] = []
            wecom_queue_id: int | None = None
            wecom_queue_version: int | None = None
            wecom_queue_card_id: str | None = None
            wecom_queue_event_id: int | None = None
            watch_result: dict[str, Any] | None = None
            brand_suppressed = False
            brand_now = int(clock()) if callable(clock) else int(now)
            if (
                notification
                and card_snapshot
                and int(brand_deal_cooldown_minutes or 0) > 0
            ):
                brand_kind = str(notification.get("kind") or "").strip().lower()
                snapshot_kind = str(card_snapshot.get("card_kind") or "deal").strip().lower()
                if brand_kind in {"hot", "normal", "price_drop"} and snapshot_kind == "deal":
                    display_only_value = notification.get(
                        "display_only", card_snapshot.get("display_only", None)
                    )
                    if display_only_value is None:
                        display_only_value = bool(
                            str(card_snapshot.get("category") or "").strip() == "纸品-卷纸"
                            and str(card_snapshot.get("standard_unit_label") or "").strip() == "元/卷"
                        )
                    ledger_value = notification.get(
                        "ledger_eligible",
                        card_snapshot.get("ledger_eligible", not bool(display_only_value)),
                    )
                    brand_allowed = check_brand_deal_cooldown(
                        conn=conn,
                        now=brand_now,
                        minutes=int(brand_deal_cooldown_minutes or 0),
                        owner_chat_id=notification.get("chat_id", card_snapshot.get("chat_id")),
                        kind=brand_kind,
                        category=card_snapshot.get("category"),
                        brand=card_snapshot.get("brand"),
                        standard_unit_label=card_snapshot.get("standard_unit_label"),
                        effective_unit_price=card_snapshot.get("effective_unit_price"),
                        order_total_known=card_snapshot.get("order_total_known", 0),
                        ledger_eligible=ledger_value,
                        display_only=display_only_value,
                        calc_ok=True,
                        tissue_size=card_snapshot.get("tissue_size"),
                        same_item_key=notification.get("dedup_key"),
                        current_dedup_key=notification.get("dedup_key"),
                        item_match_key=card_snapshot.get("item_match_key"),
                        exclude_event_id=int(event_id),
                    )
                    brand_suppressed = not brand_allowed
            if persist_side_effects:
                from app.pipeline import persist_analysis_side_effects

                side_payload = dict(persist_side_effects)
                side_payload.pop("conn", None)
                side_payload.pop("raise_on_error", None)
                side_payload.setdefault("event_id", int(event_id))
                side_outcome = side_payload.get("outcome")
                persist_analysis_side_effects(
                    db_path, conn=conn, raise_on_error=True, **side_payload
                )
                if side_outcome is not None:
                    action = str(getattr(side_outcome, "ledger_action", "") or "")
                    if action and "ledger=deferred" in final_reason:
                        final_reason = final_reason.replace("ledger=deferred", f"ledger={action}")
                    price_id = getattr(side_outcome, "price_history_id", None)
                    if card_snapshot is not None and price_id is not None:
                        card_snapshot = dict(card_snapshot)
                        card_snapshot["price_history_id"] = price_id
            if not brand_suppressed:
                if card_snapshot:
                    if not card_snapshot.get("card_id"):
                        card_snapshot = dict(card_snapshot)
                        card_snapshot["card_id"] = str(event_id)
                    _insert_card_snapshot_tx(conn, card_snapshot)
                if notification:
                    card_id = notification.get("card_id") or (
                        str(card_snapshot.get("card_id")) if card_snapshot and card_snapshot.get("card_id") else None
                    )
                    queue_status, queue_id = _enqueue_tx(
                        conn,
                        event_id=int(event_id),
                        chat_id=int(notification["chat_id"]),
                        html_text=str(notification["html_text"]),
                        reply_markup_json=notification.get("reply_markup_json"),
                        kind=notification.get("kind"),
                        dedup_key=notification.get("dedup_key"),
                        unit_price=notification.get("unit_price"),
                        now=int(now),
                        ttl_seconds=int(notification.get("ttl_seconds") or 7200),
                        card_id=card_id,
                    )
                    final_reason = f"{final_reason};queue={queue_status}"
                    if queue_status in {"enqueued", "updated_lower"}:
                        bcast_card_id = str(card_id) if card_id is not None else str(event_id)
                        candidate_broadcasts = list(broadcast_notifications or [])
                        candidate_wecom = wecom_notification
                        public_allowed = True
                        if below_lower_bound:
                            public_allowed = False
                            if (
                                bool(blb_public_enabled)
                                and int(blb_public_cap) > 0
                                and (candidate_broadcasts or candidate_wecom)
                            ):
                                day_prefix = f"blb_public:{_beijing_day_str(now)}:"
                                used_public = conn.execute(
                                    "SELECT COUNT(*) AS c FROM alert_dedup "
                                    "WHERE substr(dedup_key, 1, ?) = ?",
                                    (len(day_prefix), day_prefix),
                                ).fetchone()["c"]
                                if int(used_public or 0) < int(blb_public_cap):
                                    conn.execute(
                                        "INSERT OR IGNORE INTO alert_dedup "
                                        "(dedup_key, last_unit_price, last_pushed_at) VALUES (?, NULL, ?)",
                                        (day_prefix + str(event_id), int(now)),
                                    )
                                    public_allowed = True
                            if not public_allowed:
                                candidate_broadcasts = []
                                candidate_wecom = None
                                wecom_cancel_reason = (
                                    wecom_cancel_reason or "below_lower_bound_public_disabled"
                                )
                        broadcasts_for_tx = []
                        for bcast in candidate_broadcasts:
                            item = dict(bcast)
                            if not item.get("ttl_seconds"):
                                item["ttl_seconds"] = int(notification.get("ttl_seconds") or 7200)
                            broadcasts_for_tx.append(item)
                        broadcast_queue_ids = _sync_broadcast_rows_tx(
                            conn,
                            parent_queue_id=int(queue_id) if queue_id is not None else -1,
                            event_id=int(event_id),
                            card_id=bcast_card_id,
                            broadcasts=broadcasts_for_tx,
                            now=int(now),
                        )
                        sync_wecom_id, sync_wecom_version = _sync_wecom_row_tx(
                            conn,
                            parent_queue_id=int(queue_id) if queue_id is not None else -1,
                            event_id=int(event_id),
                            card_id=bcast_card_id,
                            wecom_notification=candidate_wecom,
                            unit_price=notification.get("unit_price"),
                            source_article_id=(
                                (candidate_wecom or {}).get("source_article_id")
                                if isinstance(candidate_wecom, dict) else None
                            ),
                            now=int(now),
                            ttl_seconds=int(notification.get("ttl_seconds") or 7200),
                            cancel_reason=wecom_cancel_reason,
                        )
                        if sync_wecom_id is not None and sync_wecom_version is not None:
                            wecom_queue_id = int(sync_wecom_id)
                            wecom_queue_version = int(sync_wecom_version)
                            wecom_queue_card_id = str(bcast_card_id)
                            wecom_queue_event_id = int(event_id)
                if below_lower_bound:
                    if queue_status in {"enqueued", "updated_lower"}:
                        final_reason = f"{final_reason};below_lower_bound_queued"
                    else:
                        final_reason = (
                            f"{final_reason};below_lower_bound_not_queued:"
                            f"{queue_status or 'suppressed'}"
                        )
                if watch_seen_for_deal:
                    from app.watches import record_watch_seen_for_deal

                    wm = dict(watch_seen_for_deal)
                    wm.pop("conn", None)
                    wm.setdefault("now", int(now))
                    record_watch_seen_for_deal(db_path, conn=conn, **wm)
                if watch_direct:
                    from app.watches import handle_webhook_watch_alerts

                    wd = dict(watch_direct)
                    wd.pop("conn", None)
                    wd.setdefault("event_id", int(event_id))
                    wd.setdefault("now", int(now))
                    watch_result = handle_webhook_watch_alerts(db_path, conn=conn, **wd)
            if brand_suppressed:
                kept_parts = [
                    part
                    for part in final_reason.split(";")
                    if part
                    and part != "brand_deal_cooldown_precheck"
                    and "price_drop_queued" not in part
                    and part != "brand_deal_cooldown"
                    and not part.startswith("push_queued")
                    and not part.startswith("queue=")
                ]
                kept_parts.extend(["queue=brand_cooldown", "brand_deal_cooldown"])
                final_reason = ";".join(kept_parts)
                queue_status = "brand_cooldown"
            elif "brand_deal_cooldown_precheck" in final_reason:
                final_reason = ";".join(
                    part
                    for part in final_reason.split(";")
                    if part and part != "brand_deal_cooldown_precheck"
                )
            conn.execute(
                """
                UPDATE event_log
                SET decision = ?, reason = ?,
                    llm_json = COALESCE(?, llm_json),
                    llm_model = COALESCE(?, llm_model),
                    prompt_version = COALESCE(?, prompt_version),
                    calc_version = COALESCE(?, calc_version),
                    processing_status = 'done', processed_at = ?, cache_hit = ?
                WHERE id = ?
                """,
                (
                    decision,
                    final_reason[:2048],
                    llm_json,
                    llm_model,
                    prompt_version,
                    calc_version,
                    int(now),
                    1 if cache_hit else 0,
                    int(event_id),
                ),
            )
            conn.execute("COMMIT")
            result_payload = {
                "queue_status": queue_status,
                "notification_id": queue_id,
                "broadcast_queue_ids": broadcast_queue_ids,
                "broadcast_queue_count": len(broadcast_queue_ids),
                "wecom_queue_id": wecom_queue_id,
                "wecom_queue_version": wecom_queue_version,
                "wecom_queue_card_id": wecom_queue_card_id,
                "wecom_queue_event_id": wecom_queue_event_id,
                "event_id": int(event_id),
                "reason": final_reason,
                "watch_result": watch_result,
            }
            if brand_suppressed:
                result_payload["brand_cooldown_suppressed"] = True
            return result_payload
        except Exception:
            _rollback_quietly(conn)
            raise


def alert_pending_count(db_path: str | Path, dedup_key: str | None = None) -> int:
    """Number of active delivery placeholders (optionally for one dedup key)."""
    with closing(connect(db_path)) as conn:
        if dedup_key is None:
            row = conn.execute("SELECT COUNT(*) AS c FROM alert_pending").fetchone()
        else:
            row = conn.execute(
                "SELECT COUNT(*) AS c FROM alert_pending WHERE dedup_key = ?", (dedup_key,)
            ).fetchone()
    return int(row["c"] or 0)


def expire_notifications(
    db_path: str | Path, now: int, *, timeout: float = 5.0, batch_size: int = 200
) -> int:
    with closing(connect(db_path, timeout=timeout)) as conn:
        light = conn.execute(
            "SELECT 1 FROM notify_queue WHERE status = 'pending' AND expires_at <= ? LIMIT 1",
            (int(now),),
        ).fetchone()
        if light is None:
            return 0
        try:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                "SELECT id FROM notify_queue WHERE status = 'pending' AND expires_at <= ? "
                "ORDER BY id LIMIT ?",
                (int(now), max(1, int(batch_size))),
            ).fetchall()
            ids = [int(r["id"]) for r in rows]
            for qid in ids:
                conn.execute(
                    "UPDATE notify_queue SET status = 'expired', claimed_at = NULL "
                    "WHERE id = ? AND status = 'pending' AND expires_at <= ?",
                    (qid, int(now)),
                )
                conn.execute("DELETE FROM alert_pending WHERE queue_id = ?", (qid,))
            conn.execute("COMMIT")
            return len(ids)
        except Exception:
            _rollback_quietly(conn)
            raise


def requeue_stale_claims(
    db_path: str | Path,
    now: int,
    timeout_seconds: int = 300,
    *,
    timeout: float = 5.0,
    protected_ids: Any = None,
    batch_size: int = 200,
) -> int:
    """Recover notifications stuck in 'sending' after a dispatcher crash/restart."""
    cutoff = int(now) - int(timeout_seconds)
    protected = {int(x) for x in (protected_ids or ()) if isinstance(x, (int, str)) and str(x).isdigit()}
    with closing(connect(db_path, timeout=timeout)) as conn:
        light = conn.execute(
            "SELECT 1 FROM notify_queue WHERE status = 'sending' "
            "AND (claimed_at IS NULL OR claimed_at <= ?) LIMIT 1",
            (cutoff,),
        ).fetchone()
        if light is None:
            return 0
        try:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                "SELECT id, expires_at FROM notify_queue "
                "WHERE status = 'sending' AND (claimed_at IS NULL OR claimed_at <= ?) "
                "ORDER BY id LIMIT ?",
                (cutoff, max(1, int(batch_size)) + len(protected)),
            ).fetchall()
            recovered = 0
            for row in rows:
                qid = int(row["id"])
                if qid in protected:
                    continue
                if int(row["expires_at"]) <= int(now):
                    conn.execute(
                        "UPDATE notify_queue SET status = 'expired', claimed_at = NULL "
                        "WHERE id = ? AND status = 'sending'",
                        (qid,),
                    )
                    conn.execute("DELETE FROM alert_pending WHERE queue_id = ?", (qid,))
                else:
                    conn.execute(
                        "UPDATE notify_queue SET status = 'pending', claimed_at = NULL "
                        "WHERE id = ? AND status = 'sending'",
                        (qid,),
                    )
                    recovered += 1
            conn.execute("COMMIT")
            return recovered
        except Exception:
            _rollback_quietly(conn)
            raise


def _queue_channel_clause(channel: str | None) -> str:
    """SQL channel filter applied BEFORE LIMIT (independent TG / WeCom fetches)."""
    text = str(channel or "all").strip().lower()
    if text == "tg":
        return "AND (kind IS NULL OR (kind != 'wecom' AND kind NOT LIKE 'wecom:%'))"
    if text == "wecom":
        return "AND (kind = 'wecom' OR kind LIKE 'wecom:%')"
    return ""


def fetch_due_notifications(
    db_path: str | Path, now: int, limit: int = 10, *, channel: str = "tg",
    timeout: float = 5.0,
) -> list[dict[str, Any]]:
    where_channel = _queue_channel_clause(channel)
    order = (
        "CASE WHEN kind LIKE 'broadcast:%' THEN 1 ELSE 0 END, id ASC"
        if str(channel).strip().lower() == "tg"
        else "id ASC"
    )
    with closing(connect(db_path, timeout=timeout)) as conn:
        rows = conn.execute(
            f"""
            SELECT id, event_id, chat_id, html_text, reply_markup_json, status,
                   retry_count, next_retry_at, expires_at, created_at,
                   kind, dedup_key, unit_price, claimed_at, sent_at, card_id,
                   version, parent_queue_id, last_error,
                   watch_id, watch_version, source, source_article_id
            FROM notify_queue
            WHERE status = 'pending' AND expires_at > ?
              AND (next_retry_at IS NULL OR next_retry_at <= ?)
              {where_channel}
            ORDER BY {order}
            LIMIT ?
            """,
            (int(now), int(now), int(limit)),
        ).fetchall()
    return [dict(row) for row in rows]


def claim_due_notification(
    db_path: str | Path,
    notification_id: int,
    now: int,
    *,
    channel: str | None = None,
    timeout: float = 5.0,
    protected_ids: Any = None,
) -> dict[str, Any] | None:
    """Atomically claim pending -> sending AND return the latest full row in the same txn.

    Never overwrites a row that is already ``sending``; callers must render/send the
    returned snapshot and pass its version/claimed_at to mark_notification_sent.
    """
    where_channel = _queue_channel_clause(channel)
    protected = {int(x) for x in (protected_ids or ()) if isinstance(x, (int, str)) and str(x).isdigit()}
    if int(notification_id) in protected:
        return None
    with closing(connect(db_path, timeout=timeout)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            if int(notification_id) in protected:
                conn.execute("COMMIT")
                return None
            row = conn.execute(
                f"""
                SELECT id FROM notify_queue
                WHERE id = ? AND status = 'pending' AND expires_at > ?
                  AND (next_retry_at IS NULL OR next_retry_at <= ?)
                  {where_channel}
                """,
                (int(notification_id), int(now), int(now)),
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return None
            cur = conn.execute(
                f"""
                UPDATE notify_queue
                SET status = 'sending', claimed_at = ?
                WHERE id = ? AND status = 'pending'
                  {where_channel}
                """,
                (int(now), int(notification_id)),
            )
            if not cur.rowcount:
                conn.execute("COMMIT")
                return None
            latest = conn.execute(
                """
                SELECT id, event_id, chat_id, html_text, reply_markup_json, status,
                       retry_count, next_retry_at, expires_at, created_at,
                       kind, dedup_key, unit_price, claimed_at, sent_at, card_id,
                       version, parent_queue_id, last_error,
                       watch_id, watch_version, source, source_article_id
                FROM notify_queue WHERE id = ?
                """,
                (int(notification_id),),
            ).fetchone()
            conn.execute("COMMIT")
            return dict(latest) if latest is not None else None
        except Exception:
            _rollback_quietly(conn)
            raise


def claim_notification(db_path: str | Path, notification_id: int, now: int) -> bool:
    """Backward-compatible boolean wrapper around claim_due_notification."""
    return claim_due_notification(db_path, notification_id, now) is not None


def mark_wecom_notification_sent(
    db_path: str | Path,
    notification_id: int,
    now: int,
    *,
    expected_version: int,
    expected_claimed_at: int,
    note: str | None = None,
    timeout: float = 5.0,
) -> bool:
    """Strict id+sending+version+claimed_at confirmation for WeCom accepted tasks."""
    with closing(connect(db_path, timeout=timeout)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE notify_queue
                SET status = 'sent', sent_at = ?, claimed_at = NULL,
                    next_retry_at = NULL, last_error = ?
                WHERE id = ? AND status = 'sending' AND COALESCE(version, 1) = ?
                  AND claimed_at = ?
                """,
                (
                    int(now), (str(note)[:120] if note else None),
                    int(notification_id), int(expected_version), int(expected_claimed_at),
                ),
            )
            rowcount = int(cur.rowcount or 0)
            if not rowcount:
                state = conn.execute(
                    "SELECT status, COALESCE(version, 1) AS version "
                    "FROM notify_queue WHERE id = ?",
                    (int(notification_id),),
                ).fetchone()
                if (
                    state is not None
                    and str(state["status"] or "") == "sent"
                    and int(state["version"] or 1) == int(expected_version)
                ):
                    conn.execute("COMMIT")
                    return True
            conn.execute("COMMIT")
            return bool(rowcount)
        except Exception:
            _rollback_quietly(conn)
            raise


def mark_wecom_notification_retry(
    db_path: str | Path,
    notification_id: int,
    retry_count: int,
    next_retry_at: int,
    *,
    expected_version: int,
    expected_claimed_at: int,
    last_error: str,
    timeout: float = 5.0,
) -> bool:
    with closing(connect(db_path, timeout=timeout)) as conn:
        try:
            cur = conn.execute(
                """
                UPDATE notify_queue
                SET status = 'pending', retry_count = ?, next_retry_at = ?,
                    claimed_at = NULL, last_error = ?
                WHERE id = ? AND status = 'sending' AND COALESCE(version, 1) = ?
                  AND claimed_at = ?
                """,
                (
                    int(retry_count), int(next_retry_at), str(last_error)[:1000],
                    int(notification_id), int(expected_version), int(expected_claimed_at),
                ),
            )
            return bool(cur.rowcount)
        except Exception:
            raise


def mark_wecom_notification_terminal(
    db_path: str | Path,
    notification_id: int,
    status: str,
    reason: str,
    *,
    expected_version: int,
    expected_claimed_at: int,
    timeout: float = 5.0,
) -> bool:
    if status not in {"failed_permanent", "expired", "cancelled", "expired_invalid"}:
        status = "failed_permanent"
    with closing(connect(db_path, timeout=timeout)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE notify_queue
                SET status = ?, claimed_at = NULL, next_retry_at = NULL, last_error = ?
                WHERE id = ? AND status = 'sending' AND COALESCE(version, 1) = ?
                  AND claimed_at = ?
                """,
                (
                    status, str(reason)[:1000],
                    int(notification_id), int(expected_version), int(expected_claimed_at),
                ),
            )
            conn.execute("COMMIT")
            return bool(cur.rowcount)
        except Exception:
            _rollback_quietly(conn)
            raise


def cancel_wecom_notification(
    db_path: str | Path,
    notification_id: int,
    reason: str = "wecom_cancelled",
    *,
    expected_version: int | None = None,
    expected_claimed_at: int | None = None,
    timeout: float = 5.0,
) -> bool:
    """Cancel a pending/sending WeCom row (optionally strict version+claimed_at)."""
    with closing(connect(db_path, timeout=timeout)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            if expected_version is not None or expected_claimed_at is not None:
                cur = conn.execute(
                    """
                    UPDATE notify_queue
                    SET status = 'cancelled', claimed_at = NULL, next_retry_at = NULL,
                        last_error = ?
                    WHERE id = ? AND status = 'sending' AND COALESCE(version, 1) = ?
                      AND claimed_at = ?
                    """,
                    (
                        str(reason)[:120], int(notification_id),
                        int(expected_version or 0), int(expected_claimed_at or 0),
                    ),
                )
            else:
                cur = conn.execute(
                    """
                    UPDATE notify_queue
                    SET status = 'cancelled', claimed_at = NULL, next_retry_at = NULL,
                        last_error = ?
                    WHERE id = ? AND kind LIKE 'wecom:%'
                      AND status IN ('pending', 'sending')
                    """,
                    (str(reason)[:120], int(notification_id)),
                )
            conn.execute("COMMIT")
            return bool(cur.rowcount)
        except Exception:
            _rollback_quietly(conn)
            raise


def cancel_wecom_tasks(db_path: str | Path, reason: str = "operator_stop") -> int:
    """Rollback/stop mechanism: cancel every pending/sending wecom:% task."""
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                UPDATE notify_queue
                SET status = 'cancelled', claimed_at = NULL, next_retry_at = NULL,
                    last_error = ?
                WHERE kind LIKE 'wecom:%' AND status IN ('pending', 'sending')
                """,
                (str(reason)[:120],),
            )
            conn.execute("COMMIT")
            return int(cur.rowcount or 0)
        except Exception:
            _rollback_quietly(conn)
            raise


def count_wecom_pending_sending(db_path: str | Path) -> int:
    with closing(connect(db_path)) as conn:
        row = conn.execute(
            "SELECT COUNT(*) AS c FROM notify_queue "
            "WHERE kind LIKE 'wecom:%' AND status IN ('pending', 'sending')"
        ).fetchone()
    return int(row["c"] or 0)


def cancel_removed_broadcasts(
    db_path: str | Path,
    allowed_chat_ids: Any,
    now: int | None = None,
    *,
    watch_broadcast_enabled: bool = True,
    timeout: float = 5.0,
) -> int:
    """Cancel pending/claimed broadcast rows whose target is no longer configured.

    Private rows are NEVER touched. ``watch_broadcast_enabled=False`` additionally cancels
    any pending/sending ``broadcast:watch_alert`` rows even when group ids are configured
    (default True preserves direct-call/test compatibility). Cancel reason is preserved in
    ``last_error``.
    """
    _ = now
    allowed = {int(x) for x in (allowed_chat_ids or [])}
    with closing(connect(db_path, timeout=timeout)) as conn:
        preview = conn.execute(
            "SELECT id, chat_id, kind FROM notify_queue "
            "WHERE kind LIKE 'broadcast:%' AND status IN ('pending', 'sending')"
        ).fetchall()
        needs_write = False
        for row in preview:
            kind = str(row["kind"] or "")
            if (kind == "broadcast:watch_alert" and not watch_broadcast_enabled) or int(row["chat_id"]) not in allowed:
                needs_write = True
                break
        if not needs_write:
            return 0
        try:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                """
                SELECT id, chat_id, kind FROM notify_queue
                WHERE kind LIKE 'broadcast:%' AND status IN ('pending', 'sending')
                """
            ).fetchall()
            cancelled = 0
            for row in rows:
                kind = str(row["kind"] or "")
                if kind == "broadcast:watch_alert" and not watch_broadcast_enabled:
                    reason = "watch_broadcast_disabled"
                elif int(row["chat_id"]) in allowed:
                    continue
                else:
                    reason = "broadcast_target_removed"
                cur = conn.execute(
                    """
                    UPDATE notify_queue
                    SET status = 'cancelled', claimed_at = NULL, next_retry_at = NULL,
                        last_error = ?
                    WHERE id = ? AND status IN ('pending', 'sending')
                    """,
                    (reason, int(row["id"])),
                )
                if cur.rowcount:
                    cancelled += 1
                    conn.execute("DELETE FROM alert_pending WHERE queue_id = ?", (int(row["id"]),))
            conn.execute("COMMIT")
            return cancelled
        except Exception:
            _rollback_quietly(conn)
            raise


def mark_notification_sent(
    db_path: str | Path,
    notification_id: int,
    now: int | None = None,
    *,
    expected_version: int | None = None,
    expected_claimed_at: int | None = None,
    sent_unit_price: float | None = None,
    timeout: float = 5.0,
) -> bool:
    """Confirm delivery using the actually-sent version/price + write 12h cooldown."""
    delivered_at = int(time.time() if now is None else now)
    with closing(connect(db_path, timeout=timeout)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                """
                SELECT id, dedup_key, unit_price, status, version, claimed_at
                FROM notify_queue WHERE id = ?
                """,
                (int(notification_id),),
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return False
            if expected_version is not None and int(row["version"] or 1) != int(expected_version):
                conn.execute("COMMIT")
                return False
            if row["status"] == "sent":
                conn.execute("COMMIT")
                return True
            if expected_claimed_at is not None and row["claimed_at"] != expected_claimed_at:
                conn.execute("COMMIT")
                return False
            if row["status"] not in ("sending", "pending"):
                conn.execute("COMMIT")
                return False
            actual_price = sent_unit_price if sent_unit_price is not None else row["unit_price"]
            cur = conn.execute(
                """
                UPDATE notify_queue
                SET status = 'sent', sent_at = ?, claimed_at = NULL, next_retry_at = NULL,
                    unit_price = ?, last_error = NULL
                WHERE id = ? AND status IN ('sending', 'pending')
                """,
                (delivered_at, actual_price, int(notification_id)),
            )
            if not cur.rowcount:
                conn.execute("COMMIT")
                return False
            conn.execute("DELETE FROM alert_pending WHERE queue_id = ?", (int(notification_id),))
            dedup_key = row["dedup_key"]
            if dedup_key:
                # Cooldown MUST use the actual sent price, never a newer in-DB preview.
                conn.execute(
                    """
                    INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(dedup_key) DO UPDATE SET
                        last_unit_price = excluded.last_unit_price,
                        last_pushed_at = excluded.last_pushed_at
                    """,
                    (dedup_key, actual_price, delivered_at),
                )
            conn.execute("COMMIT")
            return True
        except Exception:
            _rollback_quietly(conn)
            raise


def mark_notification_retry(
    db_path: str | Path,
    notification_id: int,
    retry_count: int,
    next_retry_at: int,
    *,
    last_error: str | None = None,
    timeout: float = 5.0,
    expected_version: int | None = None,
    expected_claimed_at: int | None = None,
) -> bool:
    with closing(connect(db_path, timeout=timeout)) as conn:
        sql = (
            "UPDATE notify_queue "
            "SET status = 'pending', retry_count = ?, next_retry_at = ?, claimed_at = NULL, "
            "last_error = ? WHERE id = ? AND status IN ('sending', 'pending')"
        )
        params: list[Any] = [int(retry_count), int(next_retry_at), last_error, int(notification_id)]
        if expected_version is not None:
            sql += " AND COALESCE(version, 1) = ?"
            params.append(int(expected_version))
        if expected_claimed_at is not None:
            sql += " AND status = 'sending' AND claimed_at = ?"
            params.append(int(expected_claimed_at))
        cur = conn.execute(sql, params)
        return bool(cur.rowcount)


def mark_notification_failed(
    db_path: str | Path, notification_id: int, status: str, reason: str = "",
    *, timeout: float = 5.0,
    expected_version: int | None = None,
    expected_claimed_at: int | None = None,
) -> bool:
    """Terminal state for permanent/migrated/cancelled notifications; preserves reason."""
    if status not in {"failed_permanent", "migrated", "cancelled"}:
        status = "failed_permanent"
    with closing(connect(db_path, timeout=timeout)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            sql = (
                "UPDATE notify_queue "
                "SET status = ?, claimed_at = NULL, next_retry_at = NULL, last_error = ? "
                "WHERE id = ? AND status IN ('pending', 'sending')"
            )
            params: list[Any] = [status, str(reason or "")[:1000], int(notification_id)]
            if expected_claimed_at is not None:
                sql += " AND status = 'sending' AND claimed_at = ?"
                params.append(int(expected_claimed_at))
            if expected_version is not None:
                sql += " AND COALESCE(version, 1) = ?"
                params.append(int(expected_version))
            cur = conn.execute(sql, params)
            if cur.rowcount:
                conn.execute("DELETE FROM alert_pending WHERE queue_id = ?", (int(notification_id),))
            conn.execute("COMMIT")
            return bool(cur.rowcount)
        except Exception:
            _rollback_quietly(conn)
            raise


def mark_notification_expired(
    db_path: str | Path, notification_id: int, reason: str | None = None,
    *, timeout: float = 5.0,
    expected_version: int | None = None,
    expected_claimed_at: int | None = None,
) -> bool:
    with closing(connect(db_path, timeout=timeout)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            if reason is None:
                sql = (
                    "UPDATE notify_queue SET status = 'expired', claimed_at = NULL "
                    "WHERE id = ? AND status IN ('pending', 'sending')"
                )
                params: list[Any] = [int(notification_id)]
            else:
                sql = (
                    "UPDATE notify_queue "
                    "SET status = 'expired', claimed_at = NULL, next_retry_at = NULL, last_error = ? "
                    "WHERE id = ? AND status IN ('pending', 'sending')"
                )
                params = [str(reason)[:1000], int(notification_id)]
            if expected_claimed_at is not None:
                sql += " AND status = 'sending' AND claimed_at = ?"
                params.append(int(expected_claimed_at))
            if expected_version is not None:
                sql += " AND COALESCE(version, 1) = ?"
                params.append(int(expected_version))
            cur = conn.execute(sql, params)
            conn.execute("DELETE FROM alert_pending WHERE queue_id = ?", (int(notification_id),))
            conn.execute("COMMIT")
            return bool(cur.rowcount)
        except Exception:
            _rollback_quietly(conn)
            raise


def mark_notification_invalid(
    db_path: str | Path, notification_id: int, *, timeout: float = 5.0
) -> None:
    """Community consensus says expired/sold out: drop silently, release placeholder, never resend."""
    with closing(connect(db_path, timeout=timeout)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                UPDATE notify_queue SET status = 'expired_invalid', claimed_at = NULL, next_retry_at = NULL
                WHERE id = ? AND status IN ('pending', 'sending')
                """,
                (int(notification_id),),
            )
            conn.execute("DELETE FROM alert_pending WHERE queue_id = ?", (int(notification_id),))
            conn.execute("COMMIT")
        except Exception:
            _rollback_quietly(conn)
            raise


# ---------------------------------------------------------------------------
# System alert (LLM config error) once-per-window throttle
# ---------------------------------------------------------------------------
def claim_system_alert(
    db_path: str | Path, alert_key: str, now: int, cooldown_seconds: int = 86400
) -> bool:
    """Return True only once per cooldown window (prevents repeated TG config alerts)."""
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT last_pushed_at FROM alert_dedup WHERE dedup_key = ?", (alert_key,)
            ).fetchone()
            if row is not None and (int(now) - int(row["last_pushed_at"])) < int(cooldown_seconds):
                conn.execute("COMMIT")
                return False
            conn.execute(
                """
                INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
                VALUES (?, NULL, ?)
                ON CONFLICT(dedup_key) DO UPDATE SET last_pushed_at = excluded.last_pushed_at
                """,
                (alert_key, int(now)),
            )
            conn.execute("COMMIT")
            return True
        except Exception:
            _rollback_quietly(conn)
            raise


# ---------------------------------------------------------------------------
# Statistics / recent rows / observability
# ---------------------------------------------------------------------------
def get_last_event_ts(db_path: str | Path) -> int | None:
    with closing(connect(db_path)) as conn:
        row = conn.execute("SELECT MAX(created_at) AS ts FROM event_log").fetchone()
        return int(row["ts"]) if row and row["ts"] is not None else None


def get_status_counts(db_path: str | Path, window_start_ts: int) -> dict[str, int | None]:
    """Phase 1 helper: counts within [window_start_ts, now] plus latest event ts."""
    with closing(connect(db_path)) as conn:
        row = conn.execute(
            """
            SELECT
                COUNT(*) AS total,
                COALESCE(SUM(CASE WHEN decision = 'dropped_dedup' THEN 1 ELSE 0 END), 0) AS deduped,
                COALESCE(SUM(CASE WHEN decision = 'dropped_rule' THEN 1 ELSE 0 END), 0) AS blocked,
                COALESCE(SUM(CASE WHEN decision = 'sampled' THEN 1 ELSE 0 END), 0) AS sampled,
                COALESCE(SUM(CASE WHEN decision = 'accepted' THEN 1 ELSE 0 END), 0) AS accepted
            FROM event_log
            WHERE created_at >= ?
            """,
            (int(window_start_ts),),
        ).fetchone()
        last_row = conn.execute("SELECT MAX(created_at) AS ts FROM event_log").fetchone()
        last_ts = int(last_row["ts"]) if last_row and last_row["ts"] is not None else None
    return {
        "total": int(row["total"]),
        "deduped": int(row["deduped"]),
        "blocked": int(row["blocked"]),
        "sampled": int(row["sampled"]),
        "accepted": int(row["accepted"]),
        "last_event_ts": last_ts,
    }


def get_dashboard_stats(
    db_path: str | Path, *, window_start_ts: int, today_start_ts: int
) -> dict[str, Any]:
    """Chinese status panel metrics."""
    with closing(connect(db_path)) as conn:
        ev = conn.execute(
            """
            SELECT
                COUNT(*) AS total,
                COALESCE(SUM(CASE WHEN decision IN ('dropped_gate','dropped_dynamic_block') THEN 1 ELSE 0 END), 0) AS gate,
                COALESCE(SUM(CASE WHEN decision IN ('dropped_rule','dropped_dedup') THEN 1 ELSE 0 END), 0) AS other_local,
                COALESCE(SUM(CASE WHEN decision IN ('dropped_non_import','dropped_non_target','dropped_unpriceable') THEN 1 ELSE 0 END), 0) AS llm_drop,
                COALESCE(SUM(CASE WHEN decision = 'analyzed' THEN 1 ELSE 0 END), 0) AS analyzed,
                COALESCE(SUM(CASE WHEN decision = 'sampled' THEN 1 ELSE 0 END), 0) AS sampled,
                COALESCE(SUM(CASE WHEN decision = 'pending' THEN 1 ELSE 0 END), 0) AS pending
            FROM event_log WHERE created_at >= ?
            """,
            (int(window_start_ts),),
        ).fetchone()
        last_ts = conn.execute("SELECT MAX(created_at) AS ts FROM event_log").fetchone()["ts"]
        ledger_today = conn.execute(
            "SELECT COUNT(*) AS c FROM price_history WHERE is_deleted = 0 AND created_at >= ?",
            (int(today_start_ts),),
        ).fetchone()["c"]
        ledger_total = conn.execute(
            "SELECT COUNT(*) AS c FROM price_history WHERE is_deleted = 0"
        ).fetchone()["c"]
        tg_queue_clause = "AND (kind IS NULL OR (kind != 'wecom' AND kind NOT LIKE 'wecom:%'))"
        pending = conn.execute(
            f"SELECT COUNT(*) AS c FROM notify_queue WHERE status = 'pending' {tg_queue_clause}"
        ).fetchone()["c"]
        sent_today = conn.execute(
            f"SELECT COUNT(*) AS c FROM notify_queue WHERE status = 'sent' AND sent_at >= ? {tg_queue_clause}",
            (int(today_start_ts),),
        ).fetchone()["c"]
        sent_total = conn.execute(
            f"SELECT COUNT(*) AS c FROM notify_queue WHERE status = 'sent' {tg_queue_clause}"
        ).fetchone()["c"]
    return {
        "total_24h": int(ev["total"]),
        "gate_24h": int(ev["gate"]),
        "other_local_24h": int(ev["other_local"]),
        "llm_drop_24h": int(ev["llm_drop"]),
        "analyzed_24h": int(ev["analyzed"]),
        "sampled_24h": int(ev["sampled"]),
        "pending_24h": int(ev["pending"]),
        "last_event_ts": int(last_ts) if last_ts is not None else None,
        "ledger_today": int(ledger_today),
        "ledger_total": int(ledger_total),
        "pending_queue": int(pending),
        "sent_today": int(sent_today),
        "sent_total": int(sent_total),
    }


def get_parse_observability(db_path: str | Path, now: int) -> dict[str, Any]:
    """Parse success/failure observability for /healthz and /status."""
    now = int(now)
    hour_ago = now - 3600
    day_start = now - (now + 8 * 3600) % 86400  # Beijing natural day start (UTC+8)
    ok_marks = ",".join("?" for _ in LLM_OK_DECISIONS)
    with closing(connect(db_path)) as conn:
        last_ok_row = conn.execute(
            f"""
            SELECT MAX(COALESCE(processed_at, created_at)) AS ts
            FROM event_log
            WHERE decision IN ({ok_marks})
            """,
            LLM_OK_DECISIONS,
        ).fetchone()
        ok_1h = conn.execute(
            f"""
            SELECT COUNT(*) AS c FROM event_log
            WHERE COALESCE(processed_at, created_at) >= ?
              AND decision IN ({ok_marks})
            """,
            (hour_ago, *LLM_OK_DECISIONS),
        ).fetchone()["c"]
        fail_1h = conn.execute(
            """
            SELECT COUNT(*) AS c FROM event_log
            WHERE COALESCE(processed_at, created_at) >= ?
              AND (reason LIKE 'llm_config_error%' OR reason LIKE 'llm_error%'
                   OR reason LIKE 'llm_retryable_error%')
            """,
            (hour_ago,),
        ).fetchone()["c"]
        budget_skips_today = conn.execute(
            """
            SELECT COUNT(*) AS c FROM event_log
            WHERE created_at >= ? AND reason LIKE 'llm_cap_reached%'
            """,
            (day_start,),
        ).fetchone()["c"]
        last_product_row = conn.execute(
            """
            SELECT MAX(sent_at) AS ts FROM notify_queue
            WHERE status = 'sent' AND sent_at IS NOT NULL
              AND (
                kind IS NULL OR (
                  kind != 'heartbeat'
                  AND kind != 'wecom'
                  AND kind != 'steal_alert'
                  AND kind NOT LIKE 'broadcast:%'
                  AND kind NOT LIKE 'wecom:%'
                )
              )
            """
        ).fetchone()
    return {
        "last_parse_ok_ts": int(last_ok_row["ts"]) if last_ok_row and last_ok_row["ts"] is not None else None,
        "parse_ok_1h": int(ok_1h),
        "parse_fail_1h": int(fail_1h),
        "budget_skips_today": int(budget_skips_today),
        "last_product_delivered_ts": (
            int(last_product_row["ts"]) if last_product_row and last_product_row["ts"] is not None else None
        ),
    }


def get_recent_events(db_path: str | Path, limit: int = 5) -> list[dict[str, Any]]:
    safe_limit = max(1, min(int(limit), 50))
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            """
            SELECT id, source, raw_title, raw_payload, decision, reason, created_at
            FROM event_log
            ORDER BY id DESC
            LIMIT ?
            """,
            (safe_limit,),
        ).fetchall()
    return [dict(row) for row in rows]


def get_recent_kept_events(db_path: str | Path, limit: int = 5) -> list[dict[str, Any]]:
    """Recent inbound deals that passed local gates (for the pretty /recent view)."""
    safe_limit = max(1, min(int(limit), 50))
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            """
            SELECT id, source, raw_title, raw_payload, decision, reason, created_at
            FROM event_log
            WHERE decision IN ('analyzed', 'sampled')
            ORDER BY id DESC
            LIMIT ?
            """,
            (safe_limit,),
        ).fetchall()
    return [dict(row) for row in rows]


def cleanup_old_events(
    db_path: str | Path,
    retention_days: int,
    *,
    dedup_retention_days: int = 7,
    now: int | None = None,
) -> tuple[int, int]:
    """Delete old event_log rows, old raw:* dedup keys and stale parse_cache entries.

    v1.1.13 also cleans expired steal claims and 14-day-old radar/dedup keys while
    NEVER deleting steal_baseline / steal_cutoff keys. LIKE prefixes containing ``_``
    are escaped explicitly.
    """
    timestamp = int(time.time() if now is None else now)
    event_cutoff = timestamp - int(retention_days) * 86400
    dedup_cutoff = timestamp - int(dedup_retention_days) * 86400
    radar_cutoff = timestamp - 14 * 86400
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur_events = conn.execute("DELETE FROM event_log WHERE created_at < ?", (event_cutoff,))
            cur_dedup = conn.execute(
                "DELETE FROM alert_dedup WHERE dedup_key LIKE 'raw:%' AND last_pushed_at < ?",
                (dedup_cutoff,),
            )
            conn.execute(
                "DELETE FROM parse_cache WHERE updated_at < ?",
                (timestamp - max(int(dedup_retention_days), 14) * 86400,),
            )
            conn.execute(
                "DELETE FROM watch_seen WHERE COALESCE(last_seen_at, first_seen_at) < ?",
                (timestamp - 14 * 86400,),
            )
            # Expired short-term radar claims (expiry stored in last_pushed_at).
            conn.execute(
                "DELETE FROM alert_dedup WHERE dedup_key LIKE 'steal\\_claim:%' ESCAPE '\\' "
                "AND last_pushed_at < ?",
                (timestamp,),
            )
            # 14-day radar/dedup keys; baseline and cutoff are intentionally never deleted.
            for prefix in (
                "steal\\_seen:%",
                "steal\\_eval:%",
                "steal\\_push:%",
                "blb\\_public:%",
            ):
                conn.execute(
                    f"DELETE FROM alert_dedup WHERE dedup_key LIKE '{prefix}' ESCAPE '\\' "
                    "AND last_pushed_at < ?",
                    (radar_cutoff,),
                )
            # v1.1.17 WeCom poster quota keys: 14-day daily keys, 62-day monthly keys,
            # always preserving today's / this month's keys and never touching other keys.
            bj_tz = timezone(timedelta(hours=8))
            now_dt = datetime.fromtimestamp(timestamp, tz=bj_tz)
            today_str = now_dt.strftime("%Y-%m-%d")
            current_month = today_str[:7]
            day_cutoff = (now_dt - timedelta(days=14)).strftime("%Y-%m-%d")
            month_cutoff = (now_dt - timedelta(days=62)).strftime("%Y-%m")
            cover_rows = conn.execute(
                "SELECT dedup_key FROM alert_dedup "
                "WHERE dedup_key LIKE 'wecom\\_cover\\_day:%' ESCAPE '\\' "
                "OR dedup_key LIKE 'wecom\\_cover\\_month:%' ESCAPE '\\'"
            ).fetchall()
            for row in cover_rows:
                key = str(row["dedup_key"] or "")
                if key.startswith(WECOM_COVER_DAY_PREFIX):
                    suffix = key.rsplit(":", 1)[-1]
                    try:
                        datetime.strptime(suffix, "%Y-%m-%d")
                    except ValueError:
                        continue
                    if suffix != today_str and suffix <= day_cutoff:
                        conn.execute("DELETE FROM alert_dedup WHERE dedup_key = ?", (key,))
                elif key.startswith(WECOM_COVER_MONTH_PREFIX):
                    suffix = key.rsplit(":", 1)[-1]
                    try:
                        datetime.strptime(suffix, "%Y-%m")
                    except ValueError:
                        continue
                    if suffix != current_month and suffix <= month_cutoff:
                        conn.execute("DELETE FROM alert_dedup WHERE dedup_key = ?", (key,))
            conn.execute("COMMIT")
        except Exception:
            _rollback_quietly(conn)
            raise
    return int(cur_events.rowcount or 0), int(cur_dedup.rowcount or 0)


# ===========================================================================
# v1.1.17 WeCom V2 cover: local conservative quota + fixed decision
# (alert_dedup only; zero schema change)
# ===========================================================================
WECOM_COVER_DAY_PREFIX = "wecom_cover_day:"
WECOM_COVER_MONTH_PREFIX = "wecom_cover_month:"


def _wecom_cover_quota_keys(
    corp_fingerprint: str, now: int
) -> tuple[str, str, str, str]:
    day = _beijing_day_str(now)
    month = day[:7]
    fp = str(corp_fingerprint or "")
    return (
        f"{WECOM_COVER_DAY_PREFIX}{fp}:{day}",
        f"{WECOM_COVER_MONTH_PREFIX}{fp}:{month}",
        day,
        month,
    )


def _cover_quota_count(raw: Any) -> int:
    """Parse an existing quota cell; any non-integer/negative/NULL value is corrupt."""
    if raw is None or isinstance(raw, bool):
        raise ValueError("invalid quota value")
    if isinstance(raw, int):
        value = raw
    elif isinstance(raw, float):
        if not math.isfinite(raw) or raw < 0 or not raw.is_integer():
            raise ValueError("invalid quota value")
        value = int(raw)
    else:
        raise ValueError("invalid quota type")
    if value < 0:
        raise ValueError("invalid quota value")
    return int(value)


def reserve_wecom_cover_quota(
    db_path: str | Path,
    *,
    corp_fingerprint: str,
    now: int,
    daily_cap: int,
    monthly_cap: int,
    timeout: float = 0.25,
) -> dict[str, Any]:
    """Atomically check day+month caps and reserve BOTH counters before upload POST."""
    if not isinstance(corp_fingerprint, str) or not corp_fingerprint:
        return {
            "reserved": False,
            "reason": "invalid_corp",
            "daily_used": None,
            "monthly_used": None,
        }
    if (
        isinstance(daily_cap, bool)
        or isinstance(monthly_cap, bool)
        or not isinstance(daily_cap, int)
        or not isinstance(monthly_cap, int)
        or daily_cap < 0
        or monthly_cap < 0
    ):
        return {
            "reserved": False,
            "reason": "invalid_cap",
            "daily_used": None,
            "monthly_used": None,
        }
    if daily_cap == 0 or monthly_cap == 0:
        return {
            "reserved": False,
            "reason": "quota_zero",
            "daily_used": None,
            "monthly_used": None,
        }
    day_key, month_key, day, month = _wecom_cover_quota_keys(corp_fingerprint, int(now))
    conn = None
    try:
        conn = connect(db_path, timeout=timeout)
        conn.execute("BEGIN IMMEDIATE")
        rows = conn.execute(
            "SELECT dedup_key, last_unit_price FROM alert_dedup WHERE dedup_key IN (?, ?)",
            (day_key, month_key),
        ).fetchall()
        present = {str(r["dedup_key"]): r["last_unit_price"] for r in rows}
        try:
            day_used = _cover_quota_count(present[day_key]) if day_key in present else 0
            month_used = _cover_quota_count(present[month_key]) if month_key in present else 0
        except (TypeError, ValueError):
            _rollback_quietly(conn)
            return {
                "reserved": False,
                "reason": "quota_uncertain",
                "daily_used": None,
                "monthly_used": None,
                "day": day,
                "month": month,
            }
        if day_used >= int(daily_cap):
            _rollback_quietly(conn)
            return {
                "reserved": False,
                "reason": "daily_cap_exceeded",
                "daily_used": day_used,
                "monthly_used": month_used,
                "day": day,
                "month": month,
            }
        if month_used >= int(monthly_cap):
            _rollback_quietly(conn)
            return {
                "reserved": False,
                "reason": "monthly_cap_exceeded",
                "daily_used": day_used,
                "monthly_used": month_used,
                "day": day,
                "month": month,
            }
        ts = int(now)
        for key in (day_key, month_key):
            conn.execute(
                """
                INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
                VALUES (?, 1, ?)
                ON CONFLICT(dedup_key) DO UPDATE SET
                    last_unit_price = CAST(COALESCE(last_unit_price, 0) AS INTEGER) + 1,
                    last_pushed_at = excluded.last_pushed_at
                """,
                (key, ts),
            )
        conn.execute("COMMIT")
        return {
            "reserved": True,
            "reason": "ok",
            "corp_fingerprint": corp_fingerprint,
            "daily_used": day_used + 1,
            "monthly_used": month_used + 1,
            "day": day,
            "month": month,
        }
    except Exception as exc:
        if conn is not None:
            _rollback_quietly(conn)
        if is_sqlite_lock_error(exc):
            raise
        return {
            "reserved": False,
            "reason": "db_error",
            "error": type(exc).__name__,
            "daily_used": None,
            "monthly_used": None,
        }
    finally:
        if conn is not None:
            conn.close()


def get_wecom_cover_quota_usage(
    db_path: str | Path,
    *,
    corp_fingerprint: str,
    now: int,
    timeout: float = 0.25,
) -> dict[str, Any]:
    """Read-only quota usage lookup (never creates rows or files)."""
    if not isinstance(corp_fingerprint, str) or not corp_fingerprint:
        raise ValueError("invalid corp_fingerprint")
    day_key, month_key, day, month = _wecom_cover_quota_keys(corp_fingerprint, int(now))
    path = Path(db_path)
    if not path.is_file():
        raise FileNotFoundError("database file is unavailable")
    timeout_value = max(0.05, float(timeout))
    conn = sqlite3.connect(
        f"file:{path.as_posix()}?mode=ro", uri=True, timeout=timeout_value, isolation_level=None
    )
    try:
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout={max(1, int(timeout_value * 1000))}")
        rows = conn.execute(
            "SELECT dedup_key, last_unit_price FROM alert_dedup WHERE dedup_key IN (?, ?)",
            (day_key, month_key),
        ).fetchall()
        present = {str(r["dedup_key"]): r["last_unit_price"] for r in rows}
        try:
            daily_used = _cover_quota_count(present[day_key]) if day_key in present else 0
            monthly_used = _cover_quota_count(present[month_key]) if month_key in present else 0
        except (TypeError, ValueError):
            return {
                "daily_used": None,
                "monthly_used": None,
                "day": day,
                "month": month,
                "quota_known": False,
            }
        return {
            "daily_used": daily_used,
            "monthly_used": monthly_used,
            "day": day,
            "month": month,
            "quota_known": True,
        }
    finally:
        conn.close()


def finalize_wecom_cover_decision(
    db_path: str | Path,
    *,
    queue_id: int,
    version: int,
    claimed_at: int,
    event_id: int | None,
    card_id: str | None,
    expires_at: int,
    now: int,
    kind: str,
    expected_reply_markup_json: str,
    new_picurl: str,
    hosted: bool,
    timeout: float = 0.25,
) -> dict[str, Any]:
    """Compare-and-set only the delivery row's cover + outer marker (short transaction)."""
    try:
        from app.wecom import build_wecom_decided_markup

        built = build_wecom_decided_markup(
            expected_reply_markup_json, new_picurl, hosted=bool(hosted)
        )
    except Exception:
        built = None
    if built is None:
        return {"status": "invalid", "rowcount": 0}
    new_markup, new_meta = built
    conn = None
    try:
        conn = connect(db_path, timeout=timeout)
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            """
            UPDATE notify_queue
            SET reply_markup_json = ?
            WHERE id = ? AND status = 'sending' AND COALESCE(version, 1) = ?
              AND claimed_at = ? AND event_id IS ? AND card_id IS ?
              AND expires_at = ? AND expires_at > ?
              AND kind = ? AND reply_markup_json = ?
            """,
            (
                new_markup,
                int(queue_id),
                int(version),
                int(claimed_at),
                event_id,
                card_id,
                int(expires_at),
                int(now),
                str(kind),
                str(expected_reply_markup_json),
            ),
        )
        rowcount = int(cur.rowcount or 0)
        conn.execute("COMMIT")
        return {
            "status": "updated" if rowcount else "not_matched",
            "rowcount": rowcount,
            "markup": new_markup,
            "meta": new_meta,
        }
    except Exception as exc:
        if conn is not None:
            _rollback_quietly(conn)
        if is_sqlite_lock_error(exc):
            raise
        return {
            "status": "error",
            "rowcount": 0,
            "error": type(exc).__name__,
            "markup": new_markup,
            "meta": new_meta,
        }
    finally:
        if conn is not None:
            conn.close()


# ===========================================================================
# v1.1.13 steal radar: durable dedup/claims/baselines/quota/cancel helpers
# (alert_dedup only; zero schema change)
# ===========================================================================
STEAL_SEEN_PREFIX = "steal_seen:"
STEAL_CLAIM_PREFIX = "steal_claim:"
STEAL_BASELINE_PREFIX = "steal_baseline:"
STEAL_CUTOFF_PREFIX = "steal_cutoff:"
STEAL_EVAL_PREFIX = "steal_eval:"
STEAL_PUSH_PREFIX = "steal_push:"
BLB_PUBLIC_PREFIX = "blb_public:"


def _steal_count_from_row(row: sqlite3.Row | None) -> int:
    if row is None:
        return 0
    try:
        return max(0, int(round(float(row["last_unit_price"] or 0))))
    except (TypeError, ValueError, OverflowError):
        return 0


def _steal_seen_keys(identity: Any) -> list[str]:
    return [STEAL_SEEN_PREFIX + variant for variant in lookup_identity_variants(identity)]


def _steal_seen_exists_conn(conn: sqlite3.Connection, identity: Any) -> bool:
    keys = _steal_seen_keys(identity)
    if not keys:
        return False
    placeholders = ",".join("?" for _ in keys)
    row = conn.execute(
        f"SELECT 1 FROM alert_dedup WHERE dedup_key IN ({placeholders}) LIMIT 1",
        tuple(keys),
    ).fetchone()
    return row is not None


def is_steal_seen(db_path: str | Path, identity: str) -> bool:
    with closing(connect(db_path)) as conn:
        return _steal_seen_exists_conn(conn, identity)


def mark_steal_seen(
    db_path: str | Path, identity: str, now: int | None = None
) -> bool:
    """Cross-track dedup: an actually queued daily card/watch marks radar identity seen."""
    ident = str(identity or "").strip()
    if not ident:
        return False
    timestamp = int(time.time() if now is None else now)
    with closing(connect(db_path)) as conn:
        cur = conn.execute(
            "INSERT OR IGNORE INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at) "
            "VALUES (?, NULL, ?)",
            (STEAL_SEEN_PREFIX + ident, timestamp),
        )
        return bool(cur.rowcount)


def acquire_steal_claim(
    db_path: str | Path, identity: str, now: int, *, ttl_seconds: int = 300
) -> int | None:
    """Atomically acquire/replace an expired lease; holder is a positive integer token."""
    import secrets

    timestamp = int(now)
    ttl = max(1, int(ttl_seconds))
    primary_identity = str(identity or "").strip()
    if not primary_identity:
        return None
    key = STEAL_CLAIM_PREFIX + primary_identity
    claim_keys = [
        STEAL_CLAIM_PREFIX + variant
        for variant in lookup_identity_variants(primary_identity)
    ]
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            placeholders = ",".join("?" for _ in claim_keys)
            rows = conn.execute(
                f"SELECT last_pushed_at FROM alert_dedup WHERE dedup_key IN ({placeholders})",
                tuple(claim_keys),
            ).fetchall()
            if any(int(row["last_pushed_at"] or 0) > timestamp for row in rows):
                conn.execute("COMMIT")
                return None
            holder = secrets.randbelow(2_000_000_000) + 1
            conn.execute(
                """
                INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
                VALUES (?, ?, ?)
                ON CONFLICT(dedup_key) DO UPDATE SET
                    last_unit_price = excluded.last_unit_price,
                    last_pushed_at = excluded.last_pushed_at
                """,
                (key, float(holder), timestamp + ttl),
            )
            conn.execute("COMMIT")
            return holder
        except Exception:
            _rollback_quietly(conn)
            raise


def release_steal_claim(db_path: str | Path, identity: str, holder: int | None) -> bool:
    if holder is None:
        return False
    key = STEAL_CLAIM_PREFIX + str(identity)
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "DELETE FROM alert_dedup WHERE dedup_key = ? "
                "AND CAST(COALESCE(last_unit_price, 0) AS INTEGER) = ?",
                (key, int(holder)),
            )
            conn.execute("COMMIT")
            return bool(cur.rowcount)
        except Exception:
            _rollback_quietly(conn)
            raise


def _steal_claim_held(
    conn: sqlite3.Connection, identity: str, holder: int | None, now: int
) -> bool:
    if holder is None:
        return False
    row = conn.execute(
        "SELECT last_unit_price, last_pushed_at FROM alert_dedup WHERE dedup_key = ?",
        (STEAL_CLAIM_PREFIX + str(identity),),
    ).fetchone()
    if row is None:
        return False
    try:
        held_holder = int(round(float(row["last_unit_price"] or 0)))
        expires = int(row["last_pushed_at"] or 0)
    except (TypeError, ValueError, OverflowError):
        return False
    return held_holder == int(holder) and expires > int(now)


def steal_daily_counts(db_path: str | Path, now: int | None = None) -> dict[str, Any]:
    ts = int(time.time() if now is None else now)
    day = _beijing_day_str(ts)
    with closing(connect(db_path)) as conn:
        ev = conn.execute(
            "SELECT last_unit_price FROM alert_dedup WHERE dedup_key = ?",
            (STEAL_EVAL_PREFIX + day,),
        ).fetchone()
        pu = conn.execute(
            "SELECT last_unit_price FROM alert_dedup WHERE dedup_key = ?",
            (STEAL_PUSH_PREFIX + day,),
        ).fetchone()
        base = conn.execute(
            "SELECT last_pushed_at FROM alert_dedup WHERE dedup_key = ?",
            (STEAL_BASELINE_PREFIX + "yixiaoshi",),
        ).fetchone()
        cutoff = conn.execute(
            "SELECT last_pushed_at FROM alert_dedup WHERE dedup_key = ?",
            (STEAL_CUTOFF_PREFIX + "yixiaoshi",),
        ).fetchone()
    return {
        "day": day,
        "eval_count": _steal_count_from_row(ev),
        "push_count": _steal_count_from_row(pu),
        "baseline_last_success_at": int(base["last_pushed_at"]) if base and base["last_pushed_at"] is not None else None,
        "cutoff_at": int(cutoff["last_pushed_at"]) if cutoff and cutoff["last_pushed_at"] is not None else None,
    }


def reserve_steal_eval(
    db_path: str | Path,
    *,
    identity: str,
    holder: int | None,
    day: str,
    eval_cap: int,
    push_cap: int,
    llm_cap: int,
    now: int,
    allowed: bool = True,
) -> dict[str, Any]:
    """Combined atomic quota check on ONE connection/transaction before model HTTP.

    Checks lease ownership, unseen, switches, steal_eval, steal_push and llm_usage;
    on success atomically increments llm_usage.calls and steal_eval (never mutates the
    global one-time llm_usage.notified flag).
    """
    timestamp = int(now)
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            if not allowed:
                conn.execute("COMMIT")
                return {"ok": False, "reason": "disabled"}
            if not _steal_claim_held(conn, identity, holder, timestamp):
                conn.execute("COMMIT")
                return {"ok": False, "reason": "claim_lost"}
            if _steal_seen_exists_conn(conn, identity):
                conn.execute("COMMIT")
                return {"ok": False, "reason": "seen"}
            push_row = conn.execute(
                "SELECT last_unit_price FROM alert_dedup WHERE dedup_key = ?",
                (STEAL_PUSH_PREFIX + day,),
            ).fetchone()
            push_count = _steal_count_from_row(push_row)
            if int(push_cap) <= 0 or push_count >= int(push_cap):
                conn.execute("COMMIT")
                return {"ok": False, "reason": "push_cap", "push_count": push_count}
            eval_row = conn.execute(
                "SELECT last_unit_price FROM alert_dedup WHERE dedup_key = ?",
                (STEAL_EVAL_PREFIX + day,),
            ).fetchone()
            eval_count = _steal_count_from_row(eval_row)
            if int(eval_cap) <= 0 or eval_count >= int(eval_cap):
                conn.execute("COMMIT")
                return {"ok": False, "reason": "eval_cap", "eval_count": eval_count}
            allowed_llm, llm_used, llm_limit, _first = _reserve_llm_call_conn(
                conn, day, int(llm_cap), timestamp, mark_global_notified=False
            )
            if not allowed_llm:
                conn.execute("COMMIT")
                return {
                    "ok": False, "reason": "llm_cap",
                    "llm_calls": llm_used, "llm_cap": llm_limit,
                }
            conn.execute(
                """
                INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
                VALUES (?, ?, ?)
                ON CONFLICT(dedup_key) DO UPDATE SET
                    last_unit_price = excluded.last_unit_price,
                    last_pushed_at = excluded.last_pushed_at
                """,
                (STEAL_EVAL_PREFIX + day, float(eval_count + 1), timestamp),
            )
            conn.execute("COMMIT")
            return {
                "ok": True,
                "eval_count": eval_count + 1,
                "llm_calls": llm_used,
                "llm_cap": llm_limit,
            }
        except Exception:
            _rollback_quietly(conn)
            raise


def confirm_steal_push(
    db_path: str | Path,
    *,
    identity: str,
    holder: int | None,
    day: str,
    push_cap: int,
    chat_id: int,
    now: int,
    expires_at: int,
    html_text: str,
    reply_markup_json: str | None,
    source_meta_json: str | None = None,
    source_article_id: str | None = None,
    broadcasts: list[dict[str, Any]] | None = None,
    wecom_notification: dict[str, Any] | None = None,
    allowed: bool = True,
    radar_enabled: bool | None = None,
    check_text: str | None = None,
    exclude_keywords: list[str] | None = None,
    dynamic_keywords: list[str] | None = None,
) -> dict[str, Any]:
    """Atomically final-check and write seen + push count + private/public tasks.

    The final BEGIN IMMEDIATE transaction re-checks lease ownership, expiry/time,
    switches, dynamic blocklist/exclude keywords, unseen state and daily push cap
    before writing anything; the owner lease is released inside the same txn on
    both success and terminal rejection.
    """
    timestamp = int(now)
    expiry = min(int(expires_at), timestamp + 7200)
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")

            def _release_lease() -> None:
                if holder is not None:
                    conn.execute(
                        "DELETE FROM alert_dedup WHERE dedup_key = ? "
                        "AND CAST(COALESCE(last_unit_price, 0) AS INTEGER) = ?",
                        (STEAL_CLAIM_PREFIX + str(identity), int(holder)),
                    )

            def _fail(reason: str, **extra: Any) -> dict[str, Any]:
                _release_lease()
                conn.execute("COMMIT")
                out: dict[str, Any] = {"ok": False, "reason": reason}
                out.update(extra)
                return out

            if radar_enabled is not None and not bool(radar_enabled):
                return _fail("disabled")
            if not allowed:
                return _fail("disabled")
            if int(expires_at) <= timestamp or expiry <= timestamp:
                return _fail("expired")
            if not _steal_claim_held(conn, identity, holder, timestamp):
                conn.execute("COMMIT")
                return {"ok": False, "reason": "claim_lost"}
            if _steal_seen_exists_conn(conn, identity):
                return _fail("seen")
            raw_text = check_text
            if raw_text is None:
                raw_text = str(source_meta_json or "")
            folded = str(raw_text or "").casefold()
            for kw in exclude_keywords or []:
                word = str(kw or "").strip().casefold()
                if word and word in folded:
                    return _fail("excluded_keyword")
            db_keywords = [
                str(r["keyword"])
                for r in conn.execute(
                    "SELECT keyword FROM dynamic_blocklist ORDER BY created_at ASC, keyword ASC"
                ).fetchall()
            ]
            if dynamic_keywords:
                db_keywords.extend(str(k) for k in dynamic_keywords if str(k or "").strip())
            for kw in db_keywords:
                word = str(kw or "").strip().casefold()
                if word and word in folded:
                    return _fail("dynamic_block")
            push_row = conn.execute(
                "SELECT last_unit_price FROM alert_dedup WHERE dedup_key = ?",
                (STEAL_PUSH_PREFIX + day,),
            ).fetchone()
            push_count = _steal_count_from_row(push_row)
            if int(push_cap) <= 0 or push_count >= int(push_cap):
                return _fail("push_cap", push_count=push_count)
            conn.execute(
                "INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at) "
                "VALUES (?, NULL, ?)",
                (STEAL_SEEN_PREFIX + str(identity), timestamp),
            )
            conn.execute(
                """
                INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
                VALUES (?, ?, ?)
                ON CONFLICT(dedup_key) DO UPDATE SET
                    last_unit_price = excluded.last_unit_price,
                    last_pushed_at = excluded.last_pushed_at
                """,
                (STEAL_PUSH_PREFIX + day, float(push_count + 1), timestamp),
            )
            cur = conn.execute(
                """
                INSERT INTO notify_queue (
                    event_id, chat_id, html_text, reply_markup_json, status,
                    retry_count, next_retry_at, expires_at, created_at,
                    kind, dedup_key, unit_price, card_id, version, parent_queue_id,
                    watch_id, watch_version, source, source_article_id
                ) VALUES (NULL, ?, ?, ?, 'pending', 0, NULL, ?, ?, 'steal_alert',
                          NULL, NULL, NULL, 1, NULL, NULL, NULL, ?, ?)
                """,
                (
                    int(chat_id), str(html_text), reply_markup_json, expiry,
                    timestamp, source_meta_json, source_article_id,
                ),
            )
            primary_id = int(cur.lastrowid)
            broadcast_ids: list[int] = []
            for bcast in broadcasts or []:
                try:
                    b_chat = int(bcast.get("chat_id"))
                except (TypeError, ValueError):
                    continue
                if not b_chat:
                    continue
                b_expiry = min(int(bcast.get("expires_at") or expiry), expiry)
                cur_b = conn.execute(
                    """
                    INSERT INTO notify_queue (
                        event_id, chat_id, html_text, reply_markup_json, status,
                        retry_count, next_retry_at, expires_at, created_at,
                        kind, dedup_key, unit_price, card_id, version, parent_queue_id,
                        watch_id, watch_version, source, source_article_id
                    ) VALUES (NULL, ?, ?, ?, 'pending', 0, NULL, ?, ?,
                              'broadcast:steal_alert', NULL, NULL, NULL, 1, ?,
                              NULL, NULL, ?, ?)
                    """,
                    (
                        b_chat, str(bcast.get("html_text") or html_text),
                        bcast.get("reply_markup_json"), b_expiry, timestamp,
                        primary_id, source_meta_json, source_article_id,
                    ),
                )
                broadcast_ids.append(int(cur_b.lastrowid))
            wecom_id: int | None = None
            if isinstance(wecom_notification, dict):
                from app.wecom import validate_wecom_meta, parse_wecom_queue_meta

                meta = parse_wecom_queue_meta(wecom_notification.get("reply_markup_json"))
                if meta is not None and validate_wecom_meta(meta) is not None:
                    cur_w = conn.execute(
                        """
                        INSERT INTO notify_queue (
                            event_id, chat_id, html_text, reply_markup_json, status,
                            retry_count, next_retry_at, expires_at, created_at,
                            kind, dedup_key, unit_price, card_id, version, parent_queue_id,
                            watch_id, watch_version, source, source_article_id
                        ) VALUES (NULL, 0, ?, ?, 'pending', 0, NULL, ?, ?,
                                  'wecom:steal_alert', NULL, NULL, NULL, 1, ?,
                                  NULL, NULL, ?, ?)
                        """,
                        (
                            str(wecom_notification.get("html_text") or ""),
                            wecom_notification.get("reply_markup_json"),
                            min(int(wecom_notification.get("expires_at") or expiry), expiry),
                            timestamp, primary_id, source_meta_json, source_article_id,
                        ),
                    )
                    wecom_id = int(cur_w.lastrowid)
            # Release our own lease in the same transaction.
            conn.execute(
                "DELETE FROM alert_dedup WHERE dedup_key = ? "
                "AND CAST(COALESCE(last_unit_price, 0) AS INTEGER) = ?",
                (STEAL_CLAIM_PREFIX + str(identity), int(holder or 0)),
            )
            conn.execute("COMMIT")
            return {
                "ok": True,
                "notification_id": primary_id,
                "broadcast_queue_ids": broadcast_ids,
                "wecom_queue_id": wecom_id,
                "push_count": push_count + 1,
            }
        except Exception:
            _rollback_quietly(conn)
            raise


def get_steal_baseline(
    db_path: str | Path, act: str = "yixiaoshi"
) -> dict[str, Any]:
    with closing(connect(db_path)) as conn:
        base = conn.execute(
            "SELECT last_unit_price, last_pushed_at FROM alert_dedup WHERE dedup_key = ?",
            (STEAL_BASELINE_PREFIX + act,),
        ).fetchone()
        cutoff = conn.execute(
            "SELECT last_unit_price, last_pushed_at FROM alert_dedup WHERE dedup_key = ?",
            (STEAL_CUTOFF_PREFIX + act,),
        ).fetchone()
    return {
        "last_success_at": int(base["last_pushed_at"]) if base and base["last_pushed_at"] is not None else None,
        "rank_limit": int(round(float(base["last_unit_price"] or 0))) if base else None,
        "cutoff_at": int(cutoff["last_pushed_at"]) if cutoff and cutoff["last_pushed_at"] is not None else None,
    }


def write_steal_baseline(
    db_path: str | Path,
    *,
    act: str,
    now: int,
    cutoff_at: int,
    rank_limit: int,
    seen_identities: list[str] | None = None,
    update_cutoff: bool = True,
) -> None:
    """Write/replace radar baseline/cutoff + silently mark current items seen in ONE tx."""
    timestamp = int(now)
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                """
                INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
                VALUES (?, ?, ?)
                ON CONFLICT(dedup_key) DO UPDATE SET
                    last_unit_price = excluded.last_unit_price,
                    last_pushed_at = excluded.last_pushed_at
                """,
                (STEAL_BASELINE_PREFIX + act, float(int(rank_limit)), timestamp),
            )
            if update_cutoff:
                conn.execute(
                    """
                    INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(dedup_key) DO UPDATE SET
                        last_unit_price = excluded.last_unit_price,
                        last_pushed_at = excluded.last_pushed_at
                    """,
                    (STEAL_CUTOFF_PREFIX + act, float(int(rank_limit)), int(cutoff_at)),
                )
            for identity in seen_identities or []:
                if not str(identity):
                    continue
                conn.execute(
                    "INSERT OR IGNORE INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at) "
                    "VALUES (?, NULL, ?)",
                    (STEAL_SEEN_PREFIX + str(identity), timestamp),
                )
            conn.execute("COMMIT")
        except Exception:
            _rollback_quietly(conn)
            raise


def touch_steal_baseline(
    db_path: str | Path, *, act: str, now: int, rank_limit: int
) -> None:
    """Routine successful patrol updates only baseline time/limit, never cutoff."""
    with closing(connect(db_path)) as conn:
        conn.execute(
            """
            INSERT INTO alert_dedup (dedup_key, last_unit_price, last_pushed_at)
            VALUES (?, ?, ?)
            ON CONFLICT(dedup_key) DO UPDATE SET
                last_unit_price = excluded.last_unit_price,
                last_pushed_at = excluded.last_pushed_at
            """,
            (STEAL_BASELINE_PREFIX + act, float(int(rank_limit)), int(now)),
        )


def cancel_steal_tasks(
    db_path: str | Path,
    *,
    reason: str = "steal_radar_disabled",
    channel: str = "all",
    timeout: float = 5.0,
) -> int:
    """Cancel unsent radar tasks by channel (all/private/broadcast/wecom)."""
    text = str(channel or "all").strip().lower()
    kinds_by_channel = {
        "all": ("steal_alert", "broadcast:steal_alert", "wecom:steal_alert"),
        "private": ("steal_alert",),
        "tg_private": ("steal_alert",),
        "broadcast": ("broadcast:steal_alert",),
        "tg_broadcast": ("broadcast:steal_alert",),
        "wecom": ("wecom:steal_alert",),
    }
    kinds = kinds_by_channel.get(text, kinds_by_channel["all"])
    marks = ",".join("?" for _ in kinds)
    with closing(connect(db_path, timeout=timeout)) as conn:
        light = conn.execute(
            f"SELECT 1 FROM notify_queue WHERE kind IN ({marks}) "
            "AND status IN ('pending', 'sending') LIMIT 1",
            kinds,
        ).fetchone()
        if light is None:
            return 0
        try:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                f"SELECT id FROM notify_queue WHERE kind IN ({marks}) "
                "AND status IN ('pending', 'sending')",
                kinds,
            ).fetchall()
            ids = [int(r["id"]) for r in rows]
            for qid in ids:
                conn.execute(
                    "UPDATE notify_queue SET status = 'cancelled', claimed_at = NULL, "
                    "next_retry_at = NULL, last_error = ? "
                    "WHERE id = ? AND status IN ('pending', 'sending')",
                    (str(reason)[:120], qid),
                )
                conn.execute("DELETE FROM alert_pending WHERE queue_id = ?", (qid,))
            conn.execute("COMMIT")
            return len(ids)
        except Exception:
            _rollback_quietly(conn)
            raise


def cancel_below_lower_bound_public_tasks(
    db_path: str | Path, *, reason: str = "below_lower_bound_public_disabled",
    timeout: float = 5.0,
) -> int:
    """Cancel only unsent public tasks whose snapshot is below_lower_bound (not normal spec)."""
    query = """
        SELECT q.id FROM notify_queue q
        JOIN card_snapshots c ON c.card_id = q.card_id
        WHERE q.status IN ('pending', 'sending')
          AND q.kind IN ('broadcast:spec_warning', 'wecom:spec_warning')
          AND (LOWER(COALESCE(c.card_kind, '')) = 'below_lower_bound'
               OR LOWER(COALESCE(c.tier, '')) = 'below_lower_bound')
    """
    with closing(connect(db_path, timeout=timeout)) as conn:
        light = conn.execute(query + " LIMIT 1").fetchone()
        if light is None:
            return 0
        try:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(query).fetchall()
            ids = [int(r["id"]) for r in rows]
            for qid in ids:
                conn.execute(
                    "UPDATE notify_queue SET status = 'cancelled', claimed_at = NULL, "
                    "next_retry_at = NULL, last_error = ? "
                    "WHERE id = ? AND status IN ('pending', 'sending')",
                    (str(reason)[:120], qid),
                )
                conn.execute("DELETE FROM alert_pending WHERE queue_id = ?", (qid,))
            conn.execute("COMMIT")
            return len(ids)
        except Exception:
            _rollback_quietly(conn)
            raise


# ===========================================================================
# Phase 3.1: card snapshots / media cache / purchases / feedback / sessions /
# item mutes / category state / read-only query helpers
# ===========================================================================
def get_card_snapshot(
    db_path: str | Path, card_id: str, *, timeout: float = 5.0
) -> dict[str, Any] | None:
    with closing(connect(db_path, timeout=timeout)) as conn:
        row = conn.execute("SELECT * FROM card_snapshots WHERE card_id = ?", (str(card_id),)).fetchone()
    return dict(row) if row is not None else None


def update_card_snapshot(db_path: str | Path, card_id: str, **fields: Any) -> bool:
    allowed = [c for c in fields if c in CARD_SNAPSHOT_COLUMNS and c not in {"card_id", "created_at"}]
    if not allowed:
        return False
    sets = ", ".join(f"{col} = ?" for col in allowed)
    params = [fields[col] for col in allowed] + [int(fields.get("updated_at") or time.time()), str(card_id)]
    with closing(connect(db_path)) as conn:
        cur = conn.execute(f"UPDATE card_snapshots SET {sets}, updated_at = ? WHERE card_id = ?", params)
        return bool(cur.rowcount)


def list_card_snapshots_by_price(db_path: str | Path, price_history_id: int) -> list[dict[str, Any]]:
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            "SELECT * FROM card_snapshots WHERE price_history_id = ? ORDER BY created_at DESC",
            (int(price_history_id),),
        ).fetchall()
    return [dict(r) for r in rows]


def save_media_cache(
    db_path: str | Path,
    *,
    source: str,
    post_id: str,
    media_role: str,
    source_url: str | None,
    telegram_file_id: str,
    now: int | None = None,
) -> None:
    timestamp = int(time.time() if now is None else now)
    with closing(connect(db_path)) as conn:
        conn.execute(
            """
            INSERT INTO media_cache (source, post_id, media_role, source_url, telegram_file_id, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(source, post_id, media_role) DO UPDATE SET
                source_url = excluded.source_url,
                telegram_file_id = excluded.telegram_file_id,
                updated_at = excluded.updated_at
            """,
            (source, str(post_id), media_role, source_url, telegram_file_id, timestamp),
        )


def get_media_cache(db_path: str | Path, source: str, post_id: str, media_role: str) -> dict[str, Any] | None:
    with closing(connect(db_path)) as conn:
        row = conn.execute(
            "SELECT * FROM media_cache WHERE source = ? AND post_id = ? AND media_role = ?",
            (source, str(post_id), media_role),
        ).fetchone()
    return dict(row) if row is not None else None


def _purchase_columns() -> set[str]:
    with closing(connect(":memory:")) as conn:  # pragma: no cover
        return set()
    return set()


PURCHASE_EDITABLE_COLUMNS = frozenset(
    {
        "cash_unit_price", "effective_unit_price", "standard_unit_label", "actual_total_price",
        "total_standard_units", "total_amount_text", "cash_total_cents", "effective_total_cents",
        "rebate_expected_cents", "rebate_received_cents", "buy_quantity", "units_per_order",
        "spec_summary", "note", "version", "is_deleted", "item_match_key", "series_or_product",
        "brand", "category", "product_key", "rebate_scope", "price_history_id", "bought_at",
        "cash_unit_price",
    }
)


def create_purchase_from_snapshot(
    db_path: str | Path,
    snapshot: dict[str, Any],
    *,
    chat_id: int,
    now: int,
    overrides: dict[str, Any] | None = None,
) -> tuple[int, bool]:
    """Idempotent insert keyed by (card_id, chat_id). Returns (purchase_id, created)."""
    from app.prefilter import normalize_field_text

    overrides = dict(overrides or {})
    if (
        str(snapshot.get("card_kind") or "") == "below_lower_bound"
        or str(snapshot.get("tier") or "") == "below_lower_bound"
    ):
        # Never create purchases from below-lower-bound warning cards (incl. legacy callbacks).
        return 0, False
    card_id = snapshot.get("card_id")
    cash_cents = int(overrides.get("cash_total_cents", snapshot.get("cash_total_cents") or 0))
    rebate_expected = int(overrides.get("rebate_expected_cents", snapshot.get("rebate_cash_cents") or 0))
    rebate_received = int(overrides.get("rebate_received_cents", 0))
    units = overrides.get("total_standard_units", snapshot.get("total_standard_units"))
    try:
        units_f = float(units) if units is not None else None
    except (TypeError, ValueError):
        units_f = None
    effective_cents = int(overrides.get("effective_total_cents", max(0, cash_cents - rebate_expected)))
    cash = cash_cents / 100.0
    cash_unit = (cash / units_f) if units_f and units_f > 0 else float(snapshot.get("cash_unit_price") or 0.0)
    eff_unit = (effective_cents / 100.0 / units_f) if units_f and units_f > 0 else float(snapshot.get("effective_unit_price") or 0.0)
    series = str(overrides.get("series_or_product", snapshot.get("series_or_product") or "") or "")
    brand = str(overrides.get("brand", snapshot.get("brand") or "") or "")
    category = str(overrides.get("category", snapshot.get("category") or "") or "")
    label = str(overrides.get("standard_unit_label", snapshot.get("standard_unit_label") or "") or "元/件")
    product_key = normalize_field_text(series)
    try:
        from app.calculator import PROCESSED_MEAT_CATEGORIES, PROCESSED_MEAT_MARKER, PROCESSED_MEAT_RISK_FLAG
        risk_flags = json.loads(str(snapshot.get("risk_flags_json") or "[]"))
    except Exception:
        risk_flags = []
    if (
        category in PROCESSED_MEAT_CATEGORIES
        and isinstance(risk_flags, list)
        and PROCESSED_MEAT_RISK_FLAG in risk_flags
    ):
        product_key = f"{product_key}{PROCESSED_MEAT_MARKER}"
    spec_summary = str(overrides.get("spec_summary", snapshot.get("spec_summary") or "") or "")
    buy_quantity = overrides.get("buy_quantity", snapshot.get("buy_quantity"))
    units_per_order = overrides.get("units_per_order", snapshot.get("units_per_order"))
    if units_per_order is None and units_f and buy_quantity:
        try:
            if int(buy_quantity) > 0:
                units_per_order = units_f / int(buy_quantity)
        except (TypeError, ValueError):
            units_per_order = None
    total_amount_text = f"实付{cash:.2f}元"
    if rebate_expected > 0:
        total_amount_text += f"，预计返{rebate_expected / 100:.2f}元"
    note = str(overrides.get("note") or ("" if not str(snapshot.get("card_kind") or "") == "price_reference" else "按推送卡单价参考手动补录"))
    source_value = str(overrides.get("source", snapshot.get("source") or "") or "")
    # Freeze the purchase-time reference baseline (same brand/category/series/unit,
    # [bought_at-90d, bought_at), excluding the triggering quote; >=3 valid days).
    try:
        from app.reports import compute_reference_baseline

        reference = compute_reference_baseline(
            str(db_path),
            bought_at=int(now),
            category=category,
            brand=brand,
            product_key=product_key,
            standard_unit_label=label,
            exclude_price_history_id=snapshot.get("price_history_id"),
            tissue_size=snapshot.get("tissue_size"),
            tissue_layers=snapshot.get("tissue_layers"),
        )
    except Exception:
        reference = {"unit_price": None, "sample_days": 0, "algo_version": None}
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            if card_id is not None:
                existing = conn.execute(
                    "SELECT id FROM purchase_history WHERE card_id = ? AND chat_id = ?",
                    (str(card_id), int(chat_id)),
                ).fetchone()
                if existing is not None:
                    conn.execute("COMMIT")
                    return int(existing["id"]), False
            cur = conn.execute(
                """
                INSERT INTO purchase_history (
                    price_history_id, category, brand, product_key, cash_unit_price,
                    standard_unit_label, actual_total_price, total_standard_units,
                    total_amount_text, platform, note, bought_at, card_id, chat_id,
                    series_or_product, item_match_key, spec_summary, cash_total_cents,
                    rebate_expected_cents, rebate_received_cents, effective_total_cents,
                    buy_quantity, units_per_order, rebate_scope, version, is_deleted,
                    effective_unit_price, source,
                    reference_unit_price, reference_sample_days, reference_algo_version,
                    tissue_size, tissue_layers
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, 0, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    snapshot.get("price_history_id"),
                    category,
                    brand,
                    product_key,
                    cash_unit,
                    label,
                    cash,
                    units_f,
                    total_amount_text,
                    snapshot.get("platform") or "",
                    note,
                    int(now),
                    str(card_id) if card_id is not None else None,
                    int(chat_id),
                    series,
                    str(overrides.get("item_match_key", snapshot.get("item_match_key") or "") or ""),
                    spec_summary,
                    cash_cents,
                    rebate_expected,
                    rebate_received,
                    effective_cents,
                    int(buy_quantity) if buy_quantity is not None and str(buy_quantity).strip() else None,
                    units_per_order,
                    str(overrides.get("rebate_scope", snapshot.get("rebate_scope") or "") or ""),
                    eff_unit,
                    source_value or None,
                    reference.get("unit_price"),
                    int(reference.get("sample_days") or 0),
                    reference.get("algo_version"),
                    snapshot.get("tissue_size"),
                    snapshot.get("tissue_layers"),
                ),
            )
            purchase_id = int(cur.lastrowid)
            conn.execute("COMMIT")
            return purchase_id, True
        except sqlite3.IntegrityError:
            _rollback_quietly(conn)
            if card_id is None:
                return 0, False
            with closing(connect(db_path)) as conn2:
                existing = conn2.execute(
                    "SELECT id FROM purchase_history WHERE card_id = ? AND chat_id = ?",
                    (str(card_id), int(chat_id)),
                ).fetchone()
            return (int(existing["id"]) if existing else 0), False
        except Exception:
            _rollback_quietly(conn)
            raise


def get_purchase(db_path: str | Path, purchase_id: int) -> dict[str, Any] | None:
    with closing(connect(db_path)) as conn:
        row = conn.execute("SELECT * FROM purchase_history WHERE id = ?", (int(purchase_id),)).fetchone()
    return dict(row) if row is not None else None


def get_purchase_by_card_chat(db_path: str | Path, card_id: str, chat_id: int) -> dict[str, Any] | None:
    with closing(connect(db_path)) as conn:
        row = conn.execute(
            "SELECT * FROM purchase_history WHERE card_id = ? AND chat_id = ?",
            (str(card_id), int(chat_id)),
        ).fetchone()
    return dict(row) if row is not None else None


def update_purchase_fields(
    db_path: str | Path, purchase_id: int, expected_version: int, fields: dict[str, Any]
) -> bool:
    allowed = [k for k in fields if k in PURCHASE_EDITABLE_COLUMNS and k != "version"]
    if not allowed:
        return False
    sets = ", ".join(f"{col} = ?" for col in allowed)
    params = [fields[col] for col in allowed]
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                f"UPDATE purchase_history SET {sets}, version = version + 1 WHERE id = ? AND version = ? AND is_deleted = 0",
                (*params, int(purchase_id), int(expected_version)),
            )
            ok = bool(cur.rowcount)
            conn.execute("COMMIT")
            return ok
        except Exception:
            _rollback_quietly(conn)
            raise


def undo_purchase(
    db_path: str | Path,
    purchase_id: int,
    *,
    expected_version: int | None = None,
) -> bool:
    """Soft-delete a purchase.

    Versioned callbacks must match the current version. Legacy versionless
    callbacks are accepted only for records that were never restored, so an old
    undo button can never undo a restored record.
    """
    with closing(connect(db_path)) as conn:
        if expected_version is not None:
            cur = conn.execute(
                """UPDATE purchase_history SET is_deleted = 1, version = version + 1
                   WHERE id = ? AND is_deleted = 0 AND version = ?""",
                (int(purchase_id), int(expected_version)),
            )
        else:
            cur = conn.execute(
                """UPDATE purchase_history SET is_deleted = 1, version = version + 1
                   WHERE id = ? AND is_deleted = 0 AND restored_at IS NULL""",
                (int(purchase_id),),
            )
        return bool(cur.rowcount)


def restore_purchase(
    db_path: str | Path,
    purchase_id: int,
    expected_version: int,
    *,
    chat_id: int | None = None,
    now: int | None = None,
) -> bool:
    """Atomically restore a previously soft-deleted purchase (same row, version + 1)."""
    timestamp = int(time.time() if now is None else now)
    with closing(connect(db_path)) as conn:
        clauses = "id = ? AND is_deleted = 1 AND version = ?"
        params: list[Any] = [timestamp, int(purchase_id), int(expected_version)]
        if chat_id is not None:
            clauses += " AND chat_id = ?"
            params.append(int(chat_id))
        cur = conn.execute(
            f"""UPDATE purchase_history
                SET is_deleted = 0, restored_at = ?, version = version + 1
                WHERE {clauses}""",
            tuple(params),
        )
        return bool(cur.rowcount)


def update_purchase_reference(
    db_path: str | Path,
    purchase_id: int,
    *,
    unit_price: float | None,
    sample_days: int,
    algo_version: str,
) -> bool:
    """Freeze the purchase-time savings reference snapshot (never touches money fields)."""
    with closing(connect(db_path)) as conn:
        cur = conn.execute(
            """UPDATE purchase_history
               SET reference_unit_price = ?, reference_sample_days = ?, reference_algo_version = ?
               WHERE id = ? AND reference_algo_version IS NULL""",
            (unit_price, int(sample_days), str(algo_version), int(purchase_id)),
        )
        return bool(cur.rowcount)


def list_purchases(
    db_path: str | Path,
    *,
    keyword: str = "",
    limit: int = 20,
    include_deleted: bool = False,
) -> list[dict[str, Any]]:
    clauses = [] if include_deleted else ["is_deleted = 0"]
    params: list[Any] = []
    keyword = str(keyword or "").strip()
    if keyword:
        like = f"%{keyword}%"
        clauses.append(
            "(brand LIKE ? OR series_or_product LIKE ? OR product_key LIKE ? OR category LIKE ? OR spec_summary LIKE ? OR IFNULL(note,'') LIKE ?)"
        )
        params.extend([like] * 6)
    where = (" WHERE " + " AND ".join(clauses)) if clauses else ""
    safe_limit = max(1, min(int(limit), 100))
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            f"SELECT * FROM purchase_history{where} ORDER BY bought_at DESC, id DESC LIMIT ?",
            (*params, safe_limit),
        ).fetchall()
    return [dict(r) for r in rows]


def get_purchase_history_for_match(db_path: str | Path, item_match_key: str) -> list[dict[str, Any]]:
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            "SELECT * FROM purchase_history WHERE item_match_key = ? AND is_deleted = 0 ORDER BY bought_at DESC, id DESC",
            (item_match_key,),
        ).fetchall()
    return [dict(r) for r in rows]


def get_purchase_history_for_series_prefix(db_path: str | Path, series_prefix: str) -> list[dict[str, Any]]:
    """Same-series fallback when exact spec differs (keys are prefixed brand|category|series|flavor|...)."""
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            "SELECT * FROM purchase_history WHERE item_match_key LIKE ? AND is_deleted = 0 ORDER BY bought_at DESC, id DESC",
            (str(series_prefix) + "%",),
        ).fetchall()
    return [dict(r) for r in rows]


def record_unavailable(db_path: str | Path, snapshot: dict[str, Any], chat_id: int, now: int) -> bool:
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO deal_feedback (card_id, price_history_id, feedback_type, chat_id, note, created_at)
                VALUES (?, ?, 'unavailable', ?, '', ?)
                """,
                (str(snapshot.get("card_id")), snapshot.get("price_history_id"), int(chat_id), int(now)),
            )
            created = bool(cur.rowcount)
            conn.execute("COMMIT")
            return created
        except Exception:
            _rollback_quietly(conn)
            raise


def _invalidate_wrong_calc_memory_tx(
    conn: sqlite3.Connection, snapshot: dict[str, Any], now: int
) -> None:
    """Soft-delete the wrong observation, rebuild derived memory, revoke its cooldown/tasks."""
    try:
        from app.price_memory import memory_alert_key, recompute_price_memory_conn
    except Exception:
        return
    card_id_str = str(snapshot.get("card_id")) if snapshot.get("card_id") is not None else None
    event_raw = snapshot.get("event_id")
    try:
        event_id = int(event_raw) if event_raw is not None else None
    except (TypeError, ValueError):
        event_id = None
    compare: dict[str, Any] | None = None
    raw_compare = snapshot.get("memory_compare_json")
    if isinstance(raw_compare, dict):
        compare = raw_compare
    elif isinstance(raw_compare, str) and raw_compare.strip():
        try:
            parsed = json.loads(raw_compare)
            if isinstance(parsed, dict):
                compare = parsed
        except (TypeError, ValueError):
            compare = None
    memory_key = str((compare or {}).get("memory_key") or snapshot.get("memory_key") or "").strip()
    current_price_raw = (compare or {}).get("current_price_cents")
    try:
        current_price = int(current_price_raw) if current_price_raw is not None else None
    except (TypeError, ValueError):
        current_price = None
    if memory_key:
        row = None
        if card_id_str or event_id is not None:
            clauses = ["memory_key = ?", "is_deleted = 0"]
            params: list[Any] = [memory_key]
            match: list[str] = []
            if card_id_str:
                match.append("card_id = ?")
                params.append(card_id_str)
            if event_id is not None:
                match.append("event_id = ?")
                params.append(event_id)
            row = conn.execute(
                f"""
                SELECT id FROM price_memory_observations
                WHERE {' AND '.join(clauses)} AND ({' OR '.join(match)})
                ORDER BY observed_at DESC, id DESC LIMIT 1
                """,
                tuple(params),
            ).fetchone()
        if row is None and current_price is not None:
            row = conn.execute(
                """
                SELECT id FROM price_memory_observations
                WHERE memory_key = ? AND is_deleted = 0 AND price_cents = ?
                ORDER BY observed_at DESC, id DESC LIMIT 1
                """,
                (memory_key, int(current_price)),
            ).fetchone()
        if row is None:
            row = conn.execute(
                """
                SELECT id FROM price_memory_observations
                WHERE memory_key = ? AND is_deleted = 0
                ORDER BY observed_at DESC, id DESC LIMIT 1
                """,
                (memory_key,),
            ).fetchone()
        if row is not None:
            conn.execute(
                "UPDATE price_memory_observations SET is_deleted = 1 WHERE id = ?",
                (int(row["id"]),),
            )
        recompute_price_memory_conn(conn, memory_key)
        # Revoke only this memory-drop cooldown key; other same-item valid rows remain.
        conn.execute(
            "DELETE FROM alert_dedup WHERE dedup_key = ?", (memory_alert_key(memory_key),)
        )
    # Cancel unsent queue tasks belonging to this specific card/event (incl. broadcast children).
    q_clauses: list[str] = []
    q_params: list[Any] = []
    if card_id_str:
        q_clauses.append("card_id = ?")
        q_params.append(card_id_str)
    if event_id is not None:
        q_clauses.append("event_id = ?")
        q_params.append(event_id)
    if q_clauses:
        queue_rows = conn.execute(
            f"""
            SELECT id, dedup_key, parent_queue_id FROM notify_queue
            WHERE {' OR '.join(q_clauses)}
            """,
            tuple(q_params),
        ).fetchall()
        qids = [int(r["id"]) for r in queue_rows]
        for r in queue_rows:
            if r["dedup_key"]:
                conn.execute("DELETE FROM alert_dedup WHERE dedup_key = ?", (r["dedup_key"],))
        for qid in qids:
            conn.execute(
                """
                UPDATE notify_queue
                SET status = 'cancelled', claimed_at = NULL, next_retry_at = NULL,
                    last_error = 'wrong_calc_invalidated'
                WHERE id = ? AND status IN ('pending', 'sending')
                """,
                (qid,),
            )
            conn.execute("DELETE FROM alert_pending WHERE queue_id = ?", (qid,))
            conn.execute(
                """
                UPDATE notify_queue
                SET status = 'cancelled', claimed_at = NULL, next_retry_at = NULL,
                    last_error = 'wrong_calc_invalidated'
                WHERE parent_queue_id = ?
                  AND (kind LIKE 'broadcast:%' OR kind LIKE 'wecom:%')
                  AND status IN ('pending', 'sending')
                """,
                (qid,),
            )
    _ = now


def record_wrong_calc(
    db_path: str | Path, snapshot: dict[str, Any], chat_id: int, now: int, note: str = ""
) -> tuple[bool, int | None]:
    """Soft-delete ONLY this card's strict quote + memory observation and revoke its cooldown/tasks."""
    price_id = snapshot.get("price_history_id")
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO deal_feedback (card_id, price_history_id, feedback_type, chat_id, note, created_at)
                VALUES (?, ?, 'wrong_calc', ?, ?, ?)
                """,
                (str(snapshot.get("card_id")), price_id, int(chat_id), str(note or ""), int(now)),
            )
            created = bool(cur.rowcount)
            if price_id is not None:
                conn.execute(
                    "UPDATE price_history SET is_deleted = 1 WHERE id = ? AND is_deleted = 0",
                    (int(price_id),),
                )
            if created:
                _invalidate_wrong_calc_memory_tx(conn, snapshot, int(now))
            conn.execute("COMMIT")
            return created, (int(price_id) if price_id is not None else None)
        except Exception:
            _rollback_quietly(conn)
            raise


def list_deal_feedback(db_path: str | Path, card_id: str | None = None) -> list[dict[str, Any]]:
    with closing(connect(db_path)) as conn:
        if card_id is None:
            rows = conn.execute("SELECT * FROM deal_feedback ORDER BY id DESC LIMIT 100").fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM deal_feedback WHERE card_id = ? ORDER BY id DESC", (str(card_id),)
            ).fetchall()
    return [dict(r) for r in rows]


# ---------------------------------------------------------------------------
# bot_sessions (5-minute persistent edit state)
# ---------------------------------------------------------------------------
def set_bot_session(
    db_path: str | Path,
    *,
    chat_id: int,
    purchase_id: int,
    field: str,
    prompt_message_id: int | None,
    expires_at: int,
    version: int,
    now: int | None = None,
    card_id: str | None = None,
) -> None:
    timestamp = int(time.time() if now is None else now)
    with closing(connect(db_path)) as conn:
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("DELETE FROM bot_sessions WHERE chat_id = ?", (int(chat_id),))
            conn.execute(
                """
                INSERT INTO bot_sessions (chat_id, purchase_id, field, prompt_message_id, expires_at, version, updated_at, card_id)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (int(chat_id), int(purchase_id), field, prompt_message_id, int(expires_at), int(version), timestamp, card_id),
            )
            conn.execute("COMMIT")
        except Exception:
            _rollback_quietly(conn)
            raise


def get_active_bot_session(
    db_path: str | Path,
    chat_id: int,
    now: int,
    *,
    reply_to_message_id: int | None = None,
) -> dict[str, Any] | None:
    """Return the active session for this chat; prefer exact prompt-message reply match."""
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            "SELECT * FROM bot_sessions WHERE chat_id = ? AND expires_at > ? ORDER BY updated_at DESC, rowid DESC",
            (int(chat_id), int(now)),
        ).fetchall()
    if not rows:
        return None
    if reply_to_message_id is not None:
        for row in rows:
            if row["prompt_message_id"] is not None and int(row["prompt_message_id"]) == int(reply_to_message_id):
                return dict(row)
        return None
    return dict(rows[0])


def clear_bot_sessions(db_path: str | Path, chat_id: int, purchase_id: int | None = None) -> int:
    with closing(connect(db_path)) as conn:
        if purchase_id is None:
            cur = conn.execute("DELETE FROM bot_sessions WHERE chat_id = ?", (int(chat_id),))
        else:
            cur = conn.execute(
                "DELETE FROM bot_sessions WHERE chat_id = ? AND purchase_id = ?",
                (int(chat_id), int(purchase_id)),
            )
        return int(cur.rowcount or 0)


def clear_expired_bot_sessions(db_path: str | Path, now: int) -> int:
    with closing(connect(db_path)) as conn:
        cur = conn.execute("DELETE FROM bot_sessions WHERE expires_at <= ?", (int(now),))
        return int(cur.rowcount or 0)


# ---------------------------------------------------------------------------
# item_mutes (same-item mute; exact item_match_key)
# ---------------------------------------------------------------------------
def set_item_mute(
    db_path: str | Path, item_match_key: str, label: str, muted_until: int, now: int | None = None
) -> None:
    timestamp = int(time.time() if now is None else now)
    with closing(connect(db_path)) as conn:
        conn.execute(
            """
            INSERT INTO item_mutes (item_match_key, label, muted_until, created_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(item_match_key) DO UPDATE SET
                label = excluded.label,
                muted_until = excluded.muted_until,
                created_at = excluded.created_at
            """,
            (str(item_match_key), str(label or ""), int(muted_until), timestamp),
        )


def is_item_muted(db_path: str | Path, item_match_key: str, now: int) -> bool:
    if not item_match_key:
        return False
    with closing(connect(db_path)) as conn:
        row = conn.execute(
            "SELECT muted_until FROM item_mutes WHERE item_match_key = ?", (str(item_match_key),)
        ).fetchone()
    return bool(row is not None and int(row["muted_until"]) > int(now))


def list_item_mutes(db_path: str | Path, now: int | None = None, *, include_expired: bool = False) -> list[dict[str, Any]]:
    with closing(connect(db_path)) as conn:
        if include_expired:
            rows = conn.execute("SELECT * FROM item_mutes ORDER BY muted_until DESC").fetchall()
        else:
            cutoff = int(time.time() if now is None else now)
            rows = conn.execute(
                "SELECT * FROM item_mutes WHERE muted_until > ? ORDER BY muted_until DESC", (cutoff,)
            ).fetchall()
    return [dict(r) for r in rows]


def remove_item_mutes(db_path: str | Path, keyword: str | None = None) -> int:
    with closing(connect(db_path)) as conn:
        if keyword is None or str(keyword).strip() in {"", "*", "全部", "全部同款"}:
            cur = conn.execute("DELETE FROM item_mutes")
        else:
            like = f"%{str(keyword).strip()}%"
            cur = conn.execute(
                "DELETE FROM item_mutes WHERE label LIKE ? OR item_match_key LIKE ?", (like, like)
            )
        return int(cur.rowcount or 0)


# ---------------------------------------------------------------------------
# category_state (low / muted / normal), auto-expiry
# ---------------------------------------------------------------------------
def set_category_state(
    db_path: str | Path, category: str, stock_mode: str, until_ts: int | None = None, now: int | None = None
) -> None:
    timestamp = int(time.time() if now is None else now)
    cat = str(category or "").strip()
    mode = str(stock_mode or "normal").strip().lower()
    if not cat:
        raise ValueError("category required")
    if mode == "normal":
        with closing(connect(db_path)) as conn:
            conn.execute("DELETE FROM category_state WHERE category = ?", (cat,))
        return
    with closing(connect(db_path)) as conn:
        conn.execute(
            """
            INSERT INTO category_state (category, stock_mode, until_ts, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(category) DO UPDATE SET
                stock_mode = excluded.stock_mode,
                until_ts = excluded.until_ts,
                updated_at = excluded.updated_at
            """,
            (cat, mode, int(until_ts) if until_ts is not None else None, timestamp),
        )


def list_category_states(db_path: str | Path, now: int | None = None) -> list[dict[str, Any]]:
    """Effective (non-expired) category states; expired muted rows auto-reset to normal."""
    timestamp = int(time.time() if now is None else now)
    with closing(connect(db_path)) as conn:
        rows = conn.execute("SELECT * FROM category_state ORDER BY updated_at DESC, category ASC").fetchall()
        expired = [
            r["category"]
            for r in rows
            if r["stock_mode"] == "muted" and r["until_ts"] is not None and int(r["until_ts"]) <= timestamp
        ]
        if expired:
            try:
                conn.execute("BEGIN IMMEDIATE")
                for cat in expired:
                    conn.execute(
                        "UPDATE category_state SET stock_mode = 'normal', until_ts = NULL, updated_at = ? WHERE category = ?",
                        (timestamp, cat),
                    )
                conn.execute("COMMIT")
            except Exception:
                _rollback_quietly(conn)
            rows = conn.execute("SELECT * FROM category_state ORDER BY updated_at DESC, category ASC").fetchall()
    return [dict(r) for r in rows if r["stock_mode"] != "normal"]


def _category_state_matches(state_category: str, category: str) -> bool:
    a = str(state_category or "").strip()
    b = str(category or "").strip()
    if not a or not b:
        return False
    return a == b or a in b or b in a


def get_effective_category_state(db_path: str | Path, category: str, now: int) -> dict[str, Any] | None:
    """Resolve the most specific active state (longest matching category keyword) for a category."""
    states = list_category_states(db_path, now)
    matches = [s for s in states if _category_state_matches(str(s["category"]), category)]
    if not matches:
        return None
    matches.sort(key=lambda s: len(str(s["category"])), reverse=True)
    return matches[0]


def clear_category_state(db_path: str | Path, keyword: str) -> int:
    kw = str(keyword or "").strip()
    with closing(connect(db_path)) as conn:
        if not kw or kw in {"全部", "*"}:
            cur = conn.execute("DELETE FROM category_state")
        else:
            like = f"%{kw}%"
            cur = conn.execute("DELETE FROM category_state WHERE category LIKE ? OR ? LIKE '%' || category || '%'", (like, kw))
        return int(cur.rowcount or 0)


# ---------------------------------------------------------------------------
# Read-only query helpers for 查价 / 已买 / 今天
# ---------------------------------------------------------------------------
def _summarize_price_history_rows(rows: list[Any]) -> dict[str, Any]:
    daily: dict[str, list[float]] = {}
    vals: list[float] = []
    first_ts = None
    last_ts = None
    for row in rows:
        try:
            val = float(row["effective_unit_price"])
        except (TypeError, ValueError):
            continue
        if not (val == val and val >= 0):
            continue
        day_key = str((int(row["created_at"]) + 8 * 3600) // 86400)
        daily.setdefault(day_key, []).append(val)
        vals.append(val)
        ts = int(row["created_at"])
        first_ts = ts if first_ts is None else min(first_ts, ts)
        last_ts = ts if last_ts is None else max(last_ts, ts)
    if not vals:
        return {
            "days": 0, "count": 0, "avg_unit": None, "min_unit": None,
            "first_ts": None, "last_ts": None, "rows": len(rows),
        }
    daily_mins = [min(v) for v in daily.values()]
    return {
        "days": len(daily_mins),
        "count": len(vals),
        "avg_unit": sum(daily_mins) / len(daily_mins),
        "min_unit": min(vals),
        "first_ts": first_ts,
        "last_ts": last_ts,
        "rows": len(rows),
    }


def query_price_history_keyword(db_path: str | Path, keyword: str, now: int, days: int = 90) -> dict[str, Any]:
    kw = str(keyword or "").strip()
    since = int(now) - int(days) * 86400
    like = f"%{kw}%"
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            """
            SELECT id, source, brand, category, product_key, raw_title, effective_unit_price,
                   cash_unit_price, standard_unit_label, created_at, is_deleted
            FROM price_history
            WHERE is_deleted = 0 AND created_at >= ?
              AND (brand LIKE ? OR product_key LIKE ? OR raw_title LIKE ? OR category LIKE ?)
            ORDER BY created_at ASC, id ASC
            """,
            (since, like, like, like, like),
        ).fetchall() if kw else []
    if not rows:
        return {
            "days": 0, "count": 0, "avg_unit": None, "min_unit": None,
            "first_ts": None, "last_ts": None, "rows": 0, "groups": [], "mixed": False,
        }
    buckets: dict[tuple[str, str, bool], list[Any]] = {}
    for row in rows:
        key = (
            str(row["category"] or ""),
            str(row["standard_unit_label"] or ""),
            "|调理拼接肉" in str(row["product_key"] or ""),
        )
        buckets.setdefault(key, []).append(row)
    groups: list[dict[str, Any]] = []
    for (category, unit_label, processed), group_rows in buckets.items():
        summary = _summarize_price_history_rows(group_rows)
        groups.append({
            "category": category,
            "standard_unit_label": unit_label,
            "processed": processed,
            **summary,
        })
    groups.sort(key=lambda g: (str(g["category"]), str(g["standard_unit_label"]), bool(g["processed"])))
    overall = _summarize_price_history_rows(rows)
    if len(groups) == 1:
        return {**overall, "groups": groups, "mixed": False}
    # Mixed categories/units/processed states: suppress misleading top-level average/min.
    return {
        **overall,
        "avg_unit": None,
        "min_unit": None,
        "groups": groups,
        "mixed": True,
    }


def query_purchases_keyword(db_path: str | Path, keyword: str, limit: int = 5) -> list[dict[str, Any]]:
    return list_purchases(db_path, keyword=keyword, limit=limit, include_deleted=False)


def query_today_price_rows(db_path: str | Path, day_start: int, day_end: int, limit: int = 80) -> list[dict[str, Any]]:
    with closing(connect(db_path)) as conn:
        rows = conn.execute(
            """
            SELECT * FROM price_history
            WHERE is_deleted = 0 AND created_at >= ? AND created_at < ?
            ORDER BY id DESC LIMIT ?
            """,
            (int(day_start), int(day_end), int(limit)),
        ).fetchall()
    return [dict(r) for r in rows]
