"""Health checks: system resources (psutil) and HTTP endpoints (aiohttp).

Both monitors expose the same interface -- ``async check() -> list[CheckResult]``
-- and never raise for an ordinary failure: a broken check becomes a failed
``CheckResult`` so the alert logic can treat it like any other problem.

Created by : @Nathan
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Any

import aiohttp
import psutil

LOGGER = logging.getLogger("pulse.monitor")

KIND_SYSTEM = "system"
KIND_HTTP = "http"


@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single check."""

    check_id: str  # stable identity, e.g. "system:cpu" or "http:Main website"
    kind: str  # KIND_SYSTEM | KIND_HTTP
    name: str  # human-readable label used in alerts
    ok: bool
    value: float | None  # percent for system checks, latency in ms for HTTP checks
    detail: str  # short explanation shown in logs and alerts
    timestamp: float  # unix time when the check finished


@dataclass(frozen=True)
class CheckInfo:
    """Static description of a check, used by the dashboard to list checks in a stable order."""

    check_id: str
    name: str
    kind: str
    limit: float | None  # threshold drawn as a dashed line: percent (system) or milliseconds (HTTP)


def _short(text: str, limit: int = 200) -> str:
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 3] + "..."


# --------------------------------------------------------------------------- #
# System resources
# --------------------------------------------------------------------------- #


class SystemMonitor:
    """CPU, RAM and disk usage compared against configurable thresholds."""

    def __init__(self, system_cfg: dict[str, Any]) -> None:
        thresholds = system_cfg["thresholds"]
        self._cpu_limit = float(thresholds["cpu_percent"])
        self._ram_limit = float(thresholds["ram_percent"])
        self._disk_limit = float(thresholds["disk_percent"])
        self._disk_path = str(system_cfg["disk_path"])

        # Inside Docker the host's /proc is mounted elsewhere. This must be set
        # before the first psutil call that reads from procfs.
        procfs_path = system_cfg.get("procfs_path")
        if procfs_path:
            psutil.PROCFS_PATH = str(procfs_path)

        # The first cpu_percent() call always returns a meaningless 0.0. Prime it
        # now so the first real check measures the time since start-up.
        try:
            psutil.cpu_percent(interval=None)
        except Exception as exc:  # noqa: BLE001
            LOGGER.warning("Could not prime CPU counter: %s", _short(str(exc)))

    def catalog(self) -> list[CheckInfo]:
        return [
            CheckInfo("system:cpu", "CPU usage", KIND_SYSTEM, self._cpu_limit),
            CheckInfo("system:ram", "RAM usage", KIND_SYSTEM, self._ram_limit),
            CheckInfo("system:disk", f"Disk usage ({self._disk_path})", KIND_SYSTEM, self._disk_limit),
        ]

    async def check(self) -> list[CheckResult]:
        # psutil does small blocking reads (/proc, statvfs). A worker thread keeps the event loop free.
        return await asyncio.to_thread(self._collect)

    def _collect(self) -> list[CheckResult]:
        return [
            self._measure("system:cpu", "CPU usage", self._cpu_limit, lambda: psutil.cpu_percent(interval=None)),
            self._measure("system:ram", "RAM usage", self._ram_limit, lambda: psutil.virtual_memory().percent),
            self._measure(
                "system:disk",
                f"Disk usage ({self._disk_path})",
                self._disk_limit,
                lambda: psutil.disk_usage(self._disk_path).percent,
            ),
        ]

    @staticmethod
    def _measure(check_id: str, name: str, limit: float, reader: Any) -> CheckResult:
        try:
            value = float(reader())
        except Exception as exc:  # noqa: BLE001 - e.g. disk path missing, /proc unreadable
            return CheckResult(
                check_id=check_id,
                kind=KIND_SYSTEM,
                name=name,
                ok=False,
                value=None,
                detail=_short(f"Could not read metric: {type(exc).__name__}: {exc}"),
                timestamp=time.time(),
            )
        ok = value < limit
        comparison = "below" if ok else "at or above"
        return CheckResult(
            check_id=check_id,
            kind=KIND_SYSTEM,
            name=name,
            ok=ok,
            value=value,
            detail=f"{value:.1f}% ({comparison} the {limit:g}% threshold)",
            timestamp=time.time(),
        )


# --------------------------------------------------------------------------- #
# HTTP endpoints
# --------------------------------------------------------------------------- #


class HttpMonitor:
    """Checks every configured URL concurrently: status code + response latency."""

    def __init__(self, session: aiohttp.ClientSession, targets: list[dict[str, Any]]) -> None:
        self._session = session
        self._targets = targets

    def catalog(self) -> list[CheckInfo]:
        return [
            CheckInfo(
                f"http:{target['name']}",
                str(target["name"]),
                KIND_HTTP,
                float(target["max_latency_ms"]) if target.get("max_latency_ms") is not None else None,
            )
            for target in self._targets
        ]

    async def check(self) -> list[CheckResult]:
        # Every target has its own timeout, so one hanging site cannot delay the rest.
        return list(await asyncio.gather(*(self._check_one(target) for target in self._targets)))

    async def _check_one(self, target: dict[str, Any]) -> CheckResult:
        check_id = f"http:{target['name']}"
        name = str(target["name"])
        timeout_seconds = float(target["timeout_seconds"])
        started = time.perf_counter()

        def result(ok: bool, value: float | None, detail: str) -> CheckResult:
            return CheckResult(
                check_id=check_id,
                kind=KIND_HTTP,
                name=name,
                ok=ok,
                value=value,
                detail=_short(detail),
                timestamp=time.time(),
            )

        try:
            async with self._session.request(
                target["method"],
                target["url"],
                timeout=aiohttp.ClientTimeout(total=timeout_seconds),
                ssl=bool(target["verify_tls"]),
                allow_redirects=True,
            ) as response:
                # Latency = time until the response headers arrive. The body is
                # deliberately not downloaded, so large pages cost nothing.
                latency_ms = (time.perf_counter() - started) * 1000
                status = response.status
        except asyncio.TimeoutError:
            return result(False, None, f"No response within {timeout_seconds:g}s (timeout)")
        except aiohttp.ClientError as exc:
            return result(False, None, f"Request failed: {type(exc).__name__}: {exc}")
        except Exception as exc:  # noqa: BLE001 - bad URL, DNS oddities, TLS errors, ...
            return result(False, None, f"Unexpected error: {type(exc).__name__}: {exc}")

        problems: list[str] = []
        if status not in target["expected_status"]:
            expected = ", ".join(str(code) for code in target["expected_status"])
            problems.append(f"unexpected status {status} (expected {expected})")
        max_latency = target.get("max_latency_ms")
        if max_latency is not None and latency_ms > float(max_latency):
            problems.append(f"slow response {latency_ms:.0f} ms (limit {float(max_latency):g} ms)")

        if problems:
            return result(False, latency_ms, "; ".join(problems))
        return result(True, latency_ms, f"HTTP {status} in {latency_ms:.0f} ms")
