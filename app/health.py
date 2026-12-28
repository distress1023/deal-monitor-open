"""Heartbeat (24h no-traffic) detection with retry backoff + scheduled cleanup.

Phase 1.1 fix: an alert notification only starts the 24h cooldown after the
Telegram send actually succeeds. Failed sends retry after 5m -> 15m -> 30m
(capped at 30m), and any fresh inbound event cancels a pending stale alert.
"""
from __future__ import annotations

import asyncio
import dataclasses
import logging
import time
from dataclasses import dataclass
from typing import Any, Callable, Protocol

from app.db import cleanup_old_events, get_last_event_ts

logger = logging.getLogger("deal_monitor.health")

HEARTBEAT_GAP_SECONDS = 24 * 3600
HEARTBEAT_CHECK_INTERVAL_SECONDS = 300
HEARTBEAT_ALERT_COOLDOWN_SECONDS = 24 * 3600
HEARTBEAT_RETRY_DELAYS_SECONDS: tuple[int, ...] = (5 * 60, 15 * 60, 30 * 60)
CLEANUP_INTERVAL_SECONDS = 6 * 3600

_UNSET: Any = object()


class AlertSender(Protocol):
    async def send_message(self, text: str) -> bool:  # pragma: no cover - structural typing
        ...


@dataclass
class HeartbeatDecision:
    should_alert: bool
    silent_seconds: int
    reason: str


def evaluate_heartbeat(
    last_event_ts: int | None,
    started_at: int,
    now: int,
    *,
    gap_seconds: int = HEARTBEAT_GAP_SECONDS,
    last_alert_ts: int | None = None,
    alert_cooldown_seconds: int = HEARTBEAT_ALERT_COOLDOWN_SECONDS,
) -> HeartbeatDecision:
    """Pure single-shot decision (kept for simple checks/tests).

    The live loop uses HeartbeatMonitor below, which adds send-result aware
    cooldown and short retry backoff.
    """
    baseline = int(last_event_ts) if last_event_ts is not None else int(started_at)
    silent_seconds = max(0, int(now) - baseline)
    if silent_seconds < int(gap_seconds):
        return HeartbeatDecision(False, silent_seconds, "ok")
    if last_alert_ts is not None and (int(now) - int(last_alert_ts)) < int(alert_cooldown_seconds):
        return HeartbeatDecision(False, silent_seconds, "cooldown")
    return HeartbeatDecision(True, silent_seconds, "silent")


def retry_delay_seconds(failure_count: int, delays: tuple[int, ...] = HEARTBEAT_RETRY_DELAYS_SECONDS) -> int:
    """Delay after the Nth consecutive send failure: 5m -> 15m -> 30m (then 30m)."""
    if failure_count <= 0 or not delays:
        return 0
    return int(delays[min(failure_count - 1, len(delays) - 1)])


@dataclass
class HeartbeatState:
    """In-memory heartbeat/notification state (exposed to /status)."""

    last_inbound_ts: int | None = None
    last_notify_success_ts: int | None = None
    last_product_delivered_ts: int | None = None
    last_attempt_ts: int | None = None
    failure_count: int = 0
    next_retry_ts: int | None = None
    last_error: str = ""
    alert_active: bool = False


@dataclass
class HeartbeatTickResult:
    action: str  # ok | recovered | cooldown | retry_wait | alert_sent | alert_failed | log_only
    silent_seconds: int
    attempted: bool = False
    success: bool | None = None
    retry_delay_seconds: int | None = None
    next_retry_ts: int | None = None


def build_silence_alert_text(silent_seconds: int) -> str:
    hours = max(1, int(silent_seconds) // 3600)
    return (
        f"⚠️ deal-monitor 断流告警：已约 {hours} 小时未收到任何线报入站。"
        "请检查 xianbao-pusher 容器状态与线报酷「设备托管」规则/自定义 Webhook 渠道配置。"
    )


class HeartbeatMonitor:
    """Silence monitor with send-result-aware cooldown and short retry backoff."""

    def __init__(
        self,
        db_path: str,
        started_at: int,
        *,
        sender: AlertSender | None = None,
        gap_seconds: int = HEARTBEAT_GAP_SECONDS,
        cooldown_seconds: int = HEARTBEAT_ALERT_COOLDOWN_SECONDS,
        retry_delays: tuple[int, ...] = HEARTBEAT_RETRY_DELAYS_SECONDS,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self.db_path = db_path
        self.started_at = int(started_at)
        self.sender = sender
        self.gap_seconds = int(gap_seconds)
        self.cooldown_seconds = int(cooldown_seconds)
        self.retry_delays = tuple(int(d) for d in retry_delays) or HEARTBEAT_RETRY_DELAYS_SECONDS
        self._clock = clock or (lambda: int(time.time()))
        self.state = HeartbeatState()

    # ------------------------------------------------------------------ state
    @property
    def last_notify_success_ts(self) -> int | None:
        return self.state.last_notify_success_ts

    @property
    def last_product_delivered_ts(self) -> int | None:
        return self.state.last_product_delivered_ts

    def note_inbound(self, ts: int | None = None) -> int:
        """Record the latest successfully ingested inbound event timestamp."""
        value = int(self._clock() if ts is None else ts)
        if self.state.last_inbound_ts is None or value > self.state.last_inbound_ts:
            self.state.last_inbound_ts = value
        return value

    def note_notify_success(self, ts: int | None = None) -> int:
        """Record a successfully delivered proactive notification (e.g. startup check)."""
        value = int(self._clock() if ts is None else ts)
        if self.state.last_notify_success_ts is None or value > self.state.last_notify_success_ts:
            self.state.last_notify_success_ts = value
        return value

    def note_product_delivered(self, ts: int | None = None) -> int:
        """Record a notified product card delivered by notify_queue (also updates notify success)."""
        value = int(self._clock() if ts is None else ts)
        if (
            self.state.last_product_delivered_ts is None
            or value > self.state.last_product_delivered_ts
        ):
            self.state.last_product_delivered_ts = value
        return self.note_notify_success(value)

    def snapshot(self) -> dict[str, Any]:
        return dataclasses.asdict(self.state)

    def _retry_delay(self, failure_count: int) -> int:
        return retry_delay_seconds(failure_count, self.retry_delays)

    # ------------------------------------------------------------------ tick
    async def tick(
        self,
        now: int | None = None,
        last_inbound_ts: int | None | Any = _UNSET,
    ) -> HeartbeatTickResult:
        """Run one check; optional args exist for deterministic tests."""
        current = int(self._clock() if now is None else now)
        if last_inbound_ts is _UNSET:
            try:
                last_inbound_ts = await asyncio.to_thread(get_last_event_ts, self.db_path)
            except Exception:
                logger.exception("心跳读取最近入站时间失败，沿用内部状态")
                last_inbound_ts = self.state.last_inbound_ts
        if last_inbound_ts is not None:
            inbound = int(last_inbound_ts)
            if self.state.last_inbound_ts is None or inbound > self.state.last_inbound_ts:
                self.state.last_inbound_ts = inbound

        # A fresh inbound event resets the silence clock; restart gets a full grace period.
        baseline = (
            self.started_at
            if self.state.last_inbound_ts is None
            else max(self.state.last_inbound_ts, self.started_at)
        )
        silent_seconds = max(0, current - baseline)

        if silent_seconds < self.gap_seconds:
            recovered = bool(
                self.state.alert_active
                or self.state.failure_count
                or self.state.next_retry_ts is not None
            )
            self.state.failure_count = 0
            self.state.next_retry_ts = None
            self.state.last_error = ""
            self.state.alert_active = False
            if recovered:
                logger.info(
                    "断流心跳恢复：重新收到线报入站（最近成功入站时间=%s），已取消待重试告警",
                    self.state.last_inbound_ts,
                )
                return HeartbeatTickResult("recovered", silent_seconds)
            return HeartbeatTickResult("ok", silent_seconds)

        # Silent for >= gap_seconds. Cooldown only starts from a successful send.
        last_success = self.state.last_notify_success_ts
        if last_success is not None and (current - last_success) < self.cooldown_seconds:
            return HeartbeatTickResult("cooldown", silent_seconds)

        if self.state.next_retry_ts is not None and current < self.state.next_retry_ts:
            return HeartbeatTickResult(
                "retry_wait", silent_seconds, next_retry_ts=self.state.next_retry_ts
            )

        # Attempt is due.
        self.state.last_attempt_ts = current
        message = build_silence_alert_text(silent_seconds)

        if self.sender is None:
            # No TG configured: log only once per cooldown window (no send to retry).
            logger.warning(message)
            self.state.failure_count = 0
            self.state.last_error = "notification_sender_not_configured"
            self.state.alert_active = True
            self.state.next_retry_ts = current + self.cooldown_seconds
            return HeartbeatTickResult(
                "log_only", silent_seconds, next_retry_ts=self.state.next_retry_ts
            )

        try:
            ok = bool(await self.sender.send_message(message))
            error = "" if ok else "send_message returned False"
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # network errors must behave like a failed send
            ok = False
            error = f"{type(exc).__name__}: {exc}"

        if ok:
            self.note_notify_success(current)
            self.state.failure_count = 0
            self.state.next_retry_ts = None
            self.state.last_error = ""
            self.state.alert_active = False
            logger.warning(
                "断流心跳告警发送成功（静默约 %d 小时），进入 %d 小时冷却",
                silent_seconds // 3600,
                self.cooldown_seconds // 3600,
            )
            return HeartbeatTickResult("alert_sent", silent_seconds, attempted=True, success=True)

        self.state.failure_count += 1
        self.state.alert_active = True
        self.state.last_error = error
        delay = self._retry_delay(self.state.failure_count)
        self.state.next_retry_ts = current + delay
        logger.warning(
            "断流心跳告警发送失败（连续第 %d 次）：%s；%d 秒后重试",
            self.state.failure_count,
            error,
            delay,
        )
        return HeartbeatTickResult(
            "alert_failed",
            silent_seconds,
            attempted=True,
            success=False,
            retry_delay_seconds=delay,
            next_retry_ts=self.state.next_retry_ts,
        )


async def heartbeat_loop(
    monitor: HeartbeatMonitor,
    *,
    interval_seconds: int = HEARTBEAT_CHECK_INTERVAL_SECONDS,
) -> None:
    """Periodically tick the silence monitor until cancelled."""
    while True:
        try:
            await monitor.tick()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("心跳检测任务异常（不影响 Webhook 服务）")
        await asyncio.sleep(interval_seconds)


async def cleanup_loop(
    db_path: str,
    retention_days: int,
    *,
    dedup_retention_days: int = 7,
    interval_seconds: int = CLEANUP_INTERVAL_SECONDS,
) -> None:
    """Run retention cleanup immediately at startup, then every 6 hours."""
    while True:
        try:
            deleted_events, deleted_dedup = await asyncio.to_thread(
                cleanup_old_events,
                db_path,
                retention_days,
                dedup_retention_days=dedup_retention_days,
            )
            logger.info(
                "定时清理完成：event_log 删除 %d 条（保留 %d 天），alert_dedup 删除 raw:* %d 条（保留 %d 天）",
                deleted_events,
                retention_days,
                deleted_dedup,
                dedup_retention_days,
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("定时清理任务异常（不影响 Webhook 服务）")
        await asyncio.sleep(interval_seconds)
