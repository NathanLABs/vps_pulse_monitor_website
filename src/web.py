"""Local web dashboard: a read-only page plus a tiny JSON API.

Routes (all GET):
    /             the dashboard page (src/dashboard.html)
    /api/status   latest state of every check
    /api/history  bucketed history for the sparklines (?hours=1|6|24)
    /healthz      plain "ok"

Safety defaults:
    * Listens on 127.0.0.1 only, so it is reachable from this machine alone.
    * Host-header allow-list (blocks DNS-rebinding attacks against localhost services).
    * Strict Content-Security-Policy with a per-response nonce, no external resources.
    * Strictly read-only: there is no endpoint that changes anything.

Created by : @Nathan
"""

from __future__ import annotations

import ipaddress
import logging
import secrets
import time
from pathlib import Path
from typing import Any

from aiohttp import web

from src.monitor import CheckInfo
from src.storage import STATUS_DOWN, Storage

LOGGER = logging.getLogger("pulse.web")

TEMPLATE_PATH = Path(__file__).with_name("dashboard.html")
ALLOWED_HOURS = (1, 6, 24)
HISTORY_POINTS = 120  # target number of points per chart
UPTIME_WINDOW_SECONDS = 24 * 3600
DEFAULT_ALLOWED_HOSTS = ("localhost", "127.0.0.1", "[::1]")
WILDCARD_BINDS = ("0.0.0.0", "::", "")


# --------------------------------------------------------------------------- #
# Pure helpers (no I/O, easy to test)
# --------------------------------------------------------------------------- #


def is_loopback(host: str) -> bool:
    """True when ``host`` can only be reached from this machine."""
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def hostname_of(host_header: str) -> str:
    """'LocalHost:8787' -> 'localhost', '[::1]:8787' -> '[::1]'."""
    value = host_header.strip().lower()
    if value.startswith("["):
        end = value.find("]")
        return value[: end + 1] if end != -1 else value
    return value.split(":", 1)[0]


def build_status_payload(
    *,
    checks: list[CheckInfo],
    overview: dict[str, dict[str, Any]],
    now: float,
    host_label: str,
    interval: float,
    refresh_seconds: float,
    failure_threshold: int,
) -> dict[str, Any]:
    stale_after = max(interval * 3, 60.0)
    items: list[dict[str, Any]] = []
    for info in checks:
        row = overview.get(info.check_id)
        item: dict[str, Any] = {
            "id": info.check_id,
            "name": info.name,
            "kind": info.kind,
            "limit": info.limit,
            "state": "pending",
            "stale": False,
            "value": None,
            "detail": "",
            "checked_at": None,
            "consecutive_failures": 0,
            "incident_started_at": None,
            "uptime_percent": None,
        }
        if row is not None and row["checked_at"] is not None:
            if row["status"] == STATUS_DOWN:
                state = "down"
            elif row["consecutive_failures"] > 0:
                state = "degraded"
            else:
                state = "ok"
            item.update(
                state=state,
                stale=(now - row["checked_at"]) > stale_after,
                value=row["value"],
                detail=row["detail"] or "",
                checked_at=row["checked_at"],
                consecutive_failures=row["consecutive_failures"],
                incident_started_at=row["incident_started_at"],
                uptime_percent=row["uptime_percent"],
            )
        items.append(item)

    return {
        "host": host_label,
        "generated_at": now,
        "interval_seconds": interval,
        "refresh_seconds": refresh_seconds,
        "failure_threshold": failure_threshold,
        "checks": items,
    }


def build_history_payload(
    *,
    checks: list[CheckInfo],
    series: dict[str, list[dict[str, Any]]],
    hours: int,
    now: float,
    bucket_seconds: float,
) -> dict[str, Any]:
    known = {info.check_id for info in checks}
    return {
        "hours": hours,
        "from": now - hours * 3600,
        "to": now,
        "bucket_seconds": bucket_seconds,
        "series": {check_id: points for check_id, points in series.items() if check_id in known},
    }


# --------------------------------------------------------------------------- #
# Server
# --------------------------------------------------------------------------- #


class DashboardServer:
    """Owns the aiohttp web application and its lifecycle."""

    def __init__(
        self,
        web_cfg: dict[str, Any],
        storage: Storage,
        checks: list[CheckInfo],
        host_label: str,
        interval: float,
        failure_threshold: int,
    ) -> None:
        self._host = str(web_cfg["host"])
        self._port = int(web_cfg["port"])
        self._refresh = float(web_cfg["refresh_seconds"])
        self._storage = storage
        self._checks = checks
        self._host_label = host_label
        self._interval = interval
        self._failure_threshold = failure_threshold

        extra = [str(item).strip().lower() for item in (web_cfg.get("allowed_hosts") or [])]
        self._allow_any_host = "*" in extra
        allowed = set(DEFAULT_ALLOWED_HOSTS) | {item for item in extra if item and item != "*"}
        if self._host not in WILDCARD_BINDS:
            allowed.add(f"[{self._host}]" if ":" in self._host else self._host.lower())
        self._allowed_hosts = allowed

        self._template = ""
        self._runner: web.AppRunner | None = None

    # -- lifecycle --------------------------------------------------------- #

    async def start(self) -> bool:
        """Start listening. Returns False (and logs why) if the dashboard cannot run."""
        try:
            self._template = TEMPLATE_PATH.read_text(encoding="utf-8")
        except OSError as exc:
            LOGGER.error("Dashboard disabled: cannot read %s (%s). Monitoring continues.", TEMPLATE_PATH, exc)
            return False

        runner = web.AppRunner(self._build_app(), access_log=None, shutdown_timeout=5.0)
        await runner.setup()
        try:
            await web.TCPSite(runner, self._host, self._port).start()
        except OSError as exc:
            await runner.cleanup()
            LOGGER.error(
                "Dashboard could not start on %s:%d (%s). Monitoring continues without it. "
                "Is the port already in use? Change 'web.port' in config.yaml.",
                self._host,
                self._port,
                exc,
            )
            return False
        self._runner = runner

        shown = "localhost" if self._host in WILDCARD_BINDS else (f"[{self._host}]" if ":" in self._host else self._host)
        LOGGER.info("Dashboard running at http://%s:%d", shown, self._port)
        if not is_loopback(self._host):
            LOGGER.warning(
                "The dashboard listens on %s and has no login. Anyone who can reach this port can read it. "
                "Keep it on 127.0.0.1 (use an SSH tunnel to view it remotely), or put a reverse proxy "
                "with authentication in front. Inside Docker, publish the port on 127.0.0.1 only.",
                self._host,
            )
        return True

    async def stop(self) -> None:
        if self._runner is not None:
            runner, self._runner = self._runner, None
            await runner.cleanup()
            LOGGER.info("Dashboard stopped.")

    # -- app --------------------------------------------------------------- #

    def _host_allowed(self, host_header: str) -> bool:
        return self._allow_any_host or hostname_of(host_header) in self._allowed_hosts

    def _build_app(self) -> web.Application:
        @web.middleware
        async def guard(request: web.Request, handler: Any) -> web.StreamResponse:
            if not self._host_allowed(request.headers.get("Host", "")):
                response: web.StreamResponse = web.Response(
                    status=403,
                    text="Host header not allowed. Add this address to 'web.allowed_hosts' in config.yaml.",
                )
            else:
                try:
                    response = await handler(request)
                except web.HTTPException as exc:
                    response = exc
            response.headers["X-Content-Type-Options"] = "nosniff"
            response.headers["Referrer-Policy"] = "no-referrer"
            response.headers["Cache-Control"] = "no-store"
            response.headers["X-Frame-Options"] = "DENY"
            response.headers.setdefault("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
            return response

        app = web.Application(middlewares=[guard])
        app.router.add_get("/", self._index)
        app.router.add_get("/api/status", self._status)
        app.router.add_get("/api/history", self._history)
        app.router.add_get("/healthz", self._healthz)
        return app

    # -- handlers ---------------------------------------------------------- #

    async def _index(self, request: web.Request) -> web.Response:
        nonce = secrets.token_urlsafe(16)
        csp = (
            f"default-src 'none'; script-src 'nonce-{nonce}'; style-src 'nonce-{nonce}'; "
            "connect-src 'self'; img-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
        )
        return web.Response(
            text=self._template.replace("{{NONCE}}", nonce),
            content_type="text/html",
            charset="utf-8",
            headers={"Content-Security-Policy": csp},
        )

    async def _status(self, request: web.Request) -> web.Response:
        now = time.time()
        try:
            overview = await self._storage.get_overview(since=now - UPTIME_WINDOW_SECONDS)
        except Exception:  # noqa: BLE001
            LOGGER.exception("Dashboard: could not read status")
            raise web.HTTPInternalServerError(text="Could not read the monitor database.") from None
        return web.json_response(
            build_status_payload(
                checks=self._checks,
                overview=overview,
                now=now,
                host_label=self._host_label,
                interval=self._interval,
                refresh_seconds=self._refresh,
                failure_threshold=self._failure_threshold,
            )
        )

    async def _history(self, request: web.Request) -> web.Response:
        raw = request.query.get("hours", "1")
        if not (raw.isascii() and raw.isdigit()) or int(raw) not in ALLOWED_HOURS:
            raise web.HTTPBadRequest(text="'hours' must be one of: " + ", ".join(map(str, ALLOWED_HOURS)))
        hours = int(raw)
        now = time.time()
        bucket = max(hours * 3600 / HISTORY_POINTS, self._interval)  # never finer than the check interval
        try:
            series = await self._storage.get_history(since=now - hours * 3600, bucket_seconds=bucket)
        except Exception:  # noqa: BLE001
            LOGGER.exception("Dashboard: could not read history")
            raise web.HTTPInternalServerError(text="Could not read the monitor database.") from None
        return web.json_response(
            build_history_payload(checks=self._checks, series=series, hours=hours, now=now, bucket_seconds=bucket)
        )

    async def _healthz(self, request: web.Request) -> web.Response:
        return web.Response(text="ok")
