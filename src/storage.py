"""SQLite persistence: check history and the alert cooldown state machine.

Why SQLite? Alert state must survive restarts. Without it, every restart would
forget which problems were already reported and send the same alerts again.

Tables
------
check_history  one row per executed check (purged after the retention period)
check_state    one row per check: current streak of failures and alert timestamps

Created by : @Nathan
"""

from __future__ import annotations

import asyncio
import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import aiosqlite

from src.monitor import CheckResult

LOGGER = logging.getLogger("pulse.storage")

KIND_DOWN = "DOWN"  # first alert of an incident
KIND_STILL_DOWN = "STILL_DOWN"  # reminder after the cooldown while the problem persists
KIND_RECOVERED = "RECOVERED"  # the problem is gone

STATUS_UP = "UP"
STATUS_DOWN = "DOWN"

SCHEMA_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS check_history (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    check_id   TEXT    NOT NULL,
    kind       TEXT    NOT NULL,
    ok         INTEGER NOT NULL,
    value      REAL,
    detail     TEXT,
    checked_at REAL    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_history_check_time ON check_history (check_id, checked_at);
CREATE INDEX IF NOT EXISTS idx_history_time       ON check_history (checked_at);

CREATE TABLE IF NOT EXISTS check_state (
    check_id             TEXT PRIMARY KEY,
    status               TEXT    NOT NULL,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    incident_started_at  REAL,
    last_alert_at        REAL,
    last_attempt_at      REAL,
    updated_at           REAL    NOT NULL
);
"""


@dataclass(frozen=True)
class AlertPolicy:
    """Rules that decide when an alert is allowed to fire."""

    failure_threshold: int  # consecutive failures before the first alert
    cooldown_seconds: float  # minimum time between reminders for the same problem
    send_recovery: bool  # emit a RECOVERED event when an alerted problem is fixed
    retry_gap_seconds: float  # minimum pause before re-trying an alert that was not delivered


@dataclass(frozen=True)
class AlertEvent:
    """A notification that the storage layer decided must be sent."""

    kind: str  # KIND_DOWN | KIND_STILL_DOWN | KIND_RECOVERED
    result: CheckResult  # the result that triggered the event
    consecutive_failures: int
    incident_started_at: float  # unix time of the first failure of this incident
    downtime_seconds: float | None  # time since the incident started


class Storage:
    """Thin async wrapper around one SQLite connection."""

    def __init__(self, db_path: str) -> None:
        self._path = str(db_path)
        self._db: aiosqlite.Connection | None = None
        # One lock makes every multi-statement transaction atomic, even when
        # several coroutines (check loop + alert tasks) use the connection.
        self._lock = asyncio.Lock()

    # -- lifecycle --------------------------------------------------------- #

    async def open(self) -> None:
        if self._path != ":memory:":
            Path(self._path).expanduser().parent.mkdir(parents=True, exist_ok=True)
        self._db = await aiosqlite.connect(self._path)
        try:
            await self._db.execute("PRAGMA journal_mode=WAL")
            await self._db.execute("PRAGMA synchronous=NORMAL")
            await self._db.execute("PRAGMA busy_timeout=5000")
            await self._db.executescript(_SCHEMA)
            await self._db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
            await self._db.commit()
        except Exception:
            await self.close()
            raise
        if self._path != ":memory:":
            try:
                os.chmod(self._path, 0o600)  # the history is nobody else's business
            except OSError:
                pass
        LOGGER.info("SQLite storage ready at %s", self._path)

    async def close(self) -> None:
        if self._db is not None:
            try:
                await self._db.close()
            finally:
                self._db = None

    def _conn(self) -> aiosqlite.Connection:
        if self._db is None:
            raise RuntimeError("Storage is not open. Call 'await storage.open()' first.")
        return self._db

    # -- core logic -------------------------------------------------------- #

    async def record_and_evaluate(self, result: CheckResult, policy: AlertPolicy) -> AlertEvent | None:
        """Store a result and decide, in one transaction, whether an alert is due.

        Rules:
          * Failures below ``failure_threshold`` never alert (filters short spikes).
          * The first alert (DOWN) fires when the threshold is reached.
          * While the problem persists, a reminder (STILL_DOWN) is allowed only
            once per ``cooldown_seconds`` -- measured from the last *delivered* alert.
          * An alert that was emitted but not delivered is retried no sooner than
            ``retry_gap_seconds`` later, so a dead notifier cannot cause a flood.
          * A passing check resets everything. RECOVERED is emitted only if a DOWN
            alert was really delivered earlier.
        """
        db = self._conn()
        async with self._lock:
            now = time.time()
            try:
                await db.execute(
                    "INSERT INTO check_history (check_id, kind, ok, value, detail, checked_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (result.check_id, result.kind, int(result.ok), result.value, result.detail, result.timestamp),
                )

                async with db.execute(
                    "SELECT status, consecutive_failures, incident_started_at, last_alert_at, last_attempt_at "
                    "FROM check_state WHERE check_id = ?",
                    (result.check_id,),
                ) as cursor:
                    row = await cursor.fetchone()
                status, failures, started, last_alert, last_attempt = row or (STATUS_UP, 0, None, None, None)

                event: AlertEvent | None = None

                if result.ok:
                    if status == STATUS_DOWN and last_alert is not None and policy.send_recovery:
                        event = AlertEvent(
                            kind=KIND_RECOVERED,
                            result=result,
                            consecutive_failures=failures,
                            incident_started_at=started if started is not None else now,
                            downtime_seconds=now - started if started is not None else None,
                        )
                    status, failures, started, last_alert, last_attempt = STATUS_UP, 0, None, None, None
                else:
                    failures += 1
                    if started is None:
                        started = now
                    if failures >= policy.failure_threshold:
                        status = STATUS_DOWN
                        first_alert_due = last_alert is None
                        reminder_due = last_alert is not None and now - last_alert >= policy.cooldown_seconds
                        retry_allowed = last_attempt is None or now - last_attempt >= policy.retry_gap_seconds
                        if (first_alert_due or reminder_due) and retry_allowed:
                            event = AlertEvent(
                                kind=KIND_DOWN if first_alert_due else KIND_STILL_DOWN,
                                result=result,
                                consecutive_failures=failures,
                                incident_started_at=started,
                                downtime_seconds=now - started,
                            )
                            last_attempt = now

                await db.execute(
                    "INSERT INTO check_state (check_id, status, consecutive_failures, incident_started_at, "
                    "last_alert_at, last_attempt_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?) "
                    "ON CONFLICT(check_id) DO UPDATE SET "
                    "status = excluded.status, "
                    "consecutive_failures = excluded.consecutive_failures, "
                    "incident_started_at = excluded.incident_started_at, "
                    "last_alert_at = excluded.last_alert_at, "
                    "last_attempt_at = excluded.last_attempt_at, "
                    "updated_at = excluded.updated_at",
                    (result.check_id, status, failures, started, last_alert, last_attempt, now),
                )
                await db.commit()
                return event
            except Exception:
                await db.rollback()
                raise

    async def mark_alert_sent(self, check_id: str, incident_started_at: float) -> None:
        """Start the cooldown clock after an alert was really delivered.

        The incident timestamp guards against a late confirmation of an old
        incident being applied to a newer one.
        """
        db = self._conn()
        async with self._lock:
            try:
                await db.execute(
                    "UPDATE check_state SET last_alert_at = ?, updated_at = ? "
                    "WHERE check_id = ? AND status = ? AND incident_started_at = ?",
                    (time.time(), time.time(), check_id, STATUS_DOWN, incident_started_at),
                )
                await db.commit()
            except Exception:
                await db.rollback()
                raise

    async def purge_older_than(self, days: int) -> int:
        """Delete history rows older than ``days``. Returns the number of deleted rows."""
        db = self._conn()
        cutoff = time.time() - days * 86400
        async with self._lock:
            try:
                cursor = await db.execute("DELETE FROM check_history WHERE checked_at < ?", (cutoff,))
                removed = cursor.rowcount
                await cursor.close()
                await db.commit()
                return max(removed, 0)
            except Exception:
                await db.rollback()
                raise

    # -- read side (used by the web dashboard) ------------------------------ #

    async def get_overview(self, since: float) -> dict[str, dict[str, Any]]:
        """Latest result + alert state + uptime (since ``since``) for every known check."""
        db = self._conn()
        async with self._lock:
            async with db.execute(
                "SELECT s.check_id, s.status, s.consecutive_failures, s.incident_started_at, "
                "       h.ok, h.value, h.detail, h.checked_at "
                "FROM check_state AS s "
                "LEFT JOIN check_history AS h ON h.id = ("
                "    SELECT id FROM check_history WHERE check_id = s.check_id "
                "    ORDER BY checked_at DESC, id DESC LIMIT 1)"
            ) as cursor:
                state_rows = await cursor.fetchall()
            async with db.execute(
                "SELECT check_id, AVG(ok), COUNT(*) FROM check_history WHERE checked_at >= ? GROUP BY check_id",
                (since,),
            ) as cursor:
                uptime_rows = await cursor.fetchall()

        uptime = {check_id: (avg * 100.0 if count else None) for check_id, avg, count in uptime_rows}
        overview: dict[str, dict[str, Any]] = {}
        for check_id, status, failures, started, ok, value, detail, checked_at in state_rows:
            overview[check_id] = {
                "status": status,
                "consecutive_failures": failures,
                "incident_started_at": started,
                "ok": None if ok is None else bool(ok),
                "value": value,
                "detail": detail,
                "checked_at": checked_at,
                "uptime_percent": uptime.get(check_id),
            }
        return overview

    async def get_history(self, since: float, bucket_seconds: float) -> dict[str, list[dict[str, Any]]]:
        """History since ``since``, averaged into time buckets so a chart never gets thousands of points.

        A bucket counts as failed (ok = 0) when at least one check inside it failed.
        """
        db = self._conn()
        async with self._lock:
            async with db.execute(
                "SELECT check_id, CAST(checked_at / ? AS INTEGER) AS bucket, MIN(ok), AVG(value), MIN(checked_at) "
                "FROM check_history WHERE checked_at >= ? "
                "GROUP BY check_id, bucket ORDER BY check_id, bucket",
                (bucket_seconds, since),
            ) as cursor:
                rows = await cursor.fetchall()

        series: dict[str, list[dict[str, Any]]] = {}
        for check_id, _bucket, ok, avg_value, first_seen in rows:
            series.setdefault(check_id, []).append({"t": first_seen, "ok": int(ok), "v": avg_value})
        return series
