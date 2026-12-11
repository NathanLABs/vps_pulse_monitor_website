"""vps-pulse-monitor - application entry point.

Runs an asynchronous check loop (system metrics + HTTP endpoints), persists
state in SQLite and dispatches Telegram / Discord alerts without spamming.

Usage:
    python -m src.main --config config.yaml
    python -m src.main --config config.yaml --check-config

Created by : @Nathan
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import copy
import logging
import os
import signal
import socket
import sys
import tempfile
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlparse

import aiohttp
import yaml

from src import __version__
from src.monitor import CheckResult, HttpMonitor, SystemMonitor
from src.notifier import Notifier
from src.storage import KIND_RECOVERED, AlertEvent, AlertPolicy, Storage
from src.web import DashboardServer

LOGGER = logging.getLogger("pulse")

# --------------------------------------------------------------------------- #
# Constants
# --------------------------------------------------------------------------- #

RETRY_GAP_SECONDS = 60.0  # min. pause before re-trying an alert that failed to send
PURGE_EVERY_SECONDS = 3600.0  # how often old history rows are deleted
SHUTDOWN_GRACE_SECONDS = 10.0  # max. wait for in-flight alerts on shutdown
HEARTBEAT_PATH = Path(tempfile.gettempdir()) / "pulse_heartbeat"  # used by Docker HEALTHCHECK
VALID_LOG_LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")

DEFAULT_CONFIG: dict[str, Any] = {
    "general": {
        "host_label": None,
        "check_interval_seconds": 30,
        "log_level": "INFO",
        "database_path": "data/pulse.db",
        "history_retention_days": 7,
    },
    "system": {
        "enabled": True,
        "disk_path": "/",
        "procfs_path": None,
        "thresholds": {"cpu_percent": 90, "ram_percent": 90, "disk_percent": 90},
    },
    "http": {"default_timeout_seconds": 10, "targets": []},
    "web": {
        "enabled": True,
        "host": "127.0.0.1",
        "port": 8787,
        "refresh_seconds": 5,
        "allowed_hosts": [],
    },
    "alerts": {"failure_threshold": 3, "cooldown_seconds": 1800, "send_recovery": True},
    "notifiers": {
        "retry": {"max_attempts": 5, "base_delay_seconds": 1.0, "max_delay_seconds": 30.0},
        "telegram": {"enabled": False, "bot_token": "", "chat_id": ""},
        "discord": {"enabled": False, "webhook_url": ""},
    },
}

# Environment variables override the YAML file. This keeps secrets out of it.
ENV_OVERRIDES: tuple[tuple[str, tuple[str, ...], type], ...] = (
    ("PULSE_LOG_LEVEL", ("general", "log_level"), str),
    ("PULSE_DATABASE_PATH", ("general", "database_path"), str),
    ("PULSE_DISK_PATH", ("system", "disk_path"), str),
    ("PULSE_PROCFS_PATH", ("system", "procfs_path"), str),
    ("PULSE_WEB_HOST", ("web", "host"), str),
    ("PULSE_WEB_PORT", ("web", "port"), int),
    ("PULSE_TELEGRAM_BOT_TOKEN", ("notifiers", "telegram", "bot_token"), str),
    ("PULSE_TELEGRAM_CHAT_ID", ("notifiers", "telegram", "chat_id"), str),
    ("PULSE_DISCORD_WEBHOOK_URL", ("notifiers", "discord", "webhook_url"), str),
)


# --------------------------------------------------------------------------- #
# Configuration loading & validation
# --------------------------------------------------------------------------- #


class ConfigError(ValueError):
    """Raised when the configuration is missing or invalid."""


def _number(value: Any, name: str, minimum: float, maximum: float | None = None) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"'{name}' must be a number (got {value!r}).")
    if value < minimum or (maximum is not None and value > maximum):
        bound = f"between {minimum} and {maximum}" if maximum is not None else f">= {minimum}"
        raise ConfigError(f"'{name}' must be {bound} (got {value}).")
    return value


def _integer(value: Any, name: str, minimum: int, maximum: int | None = None) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"'{name}' must be a whole number (got {value!r}).")
    _number(value, name, minimum, maximum)
    return value


def _boolean(value: Any, name: str) -> bool:
    if not isinstance(value, bool):
        raise ConfigError(f"'{name}' must be true or false (got {value!r}).")
    return value


def _real_secret(value: Any, name: str) -> str:
    text = str(value or "").strip()
    if not text or "YOUR_" in text.upper():
        raise ConfigError(
            f"'{name}' is enabled but empty or still a placeholder. Set it in config.yaml "
            "or through the matching PULSE_* environment variable (see .env.example)."
        )
    return text


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(base.get(key), dict):
            _deep_merge(base[key], value)
        else:
            base[key] = value
    return base


def _check_shape(defaults: dict[str, Any], actual: dict[str, Any], prefix: str = "") -> None:
    """Make sure every section that should be a mapping really is one."""
    for key, default in defaults.items():
        if isinstance(default, dict):
            value = actual.get(key)
            if not isinstance(value, dict):
                raise ConfigError(f"'{prefix}{key}' must be a section (mapping).")
            _check_shape(default, value, f"{prefix}{key}.")


def _apply_env_overrides(cfg: dict[str, Any]) -> None:
    for env_name, path, cast in ENV_OVERRIDES:
        raw = os.environ.get(env_name, "").strip()
        if not raw:
            continue
        try:
            value: Any = cast(raw)
        except ValueError:
            raise ConfigError(f"Environment variable {env_name} must be a whole number (got {raw!r}).") from None
        node = cfg
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = value


def _normalise_targets(http_cfg: dict[str, Any]) -> None:
    """Validate http.targets and fill in per-target defaults in place."""
    default_timeout = _number(http_cfg["default_timeout_seconds"], "http.default_timeout_seconds", 1, 120)
    targets = http_cfg["targets"] or []
    if not isinstance(targets, list):
        raise ConfigError("'http.targets' must be a list.")

    seen: set[str] = set()
    normalised: list[dict[str, Any]] = []
    for index, raw in enumerate(targets, start=1):
        where = f"http.targets[{index}]"
        if not isinstance(raw, dict):
            raise ConfigError(f"'{where}' must be a mapping with at least 'name' and 'url'.")

        name = str(raw.get("name") or "").strip()
        if not name:
            raise ConfigError(f"'{where}.name' is required.")
        if name in seen:
            raise ConfigError(f"Duplicate target name '{name}'. Names must be unique.")
        seen.add(name)

        url = str(raw.get("url") or "").strip()
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ConfigError(f"'{where}.url' must start with http:// or https:// (got {url!r}).")

        method = str(raw.get("method", "GET")).upper()
        if method not in ("GET", "HEAD"):
            raise ConfigError(f"'{where}.method' must be GET or HEAD (got {method!r}).")

        statuses = raw.get("expected_status", [200])
        if isinstance(statuses, int) and not isinstance(statuses, bool):
            statuses = [statuses]
        if (
            not isinstance(statuses, list)
            or not statuses
            or not all(isinstance(code, int) and not isinstance(code, bool) and 100 <= code <= 599 for code in statuses)
        ):
            raise ConfigError(f"'{where}.expected_status' must be a list of HTTP status codes.")

        timeout = _number(raw.get("timeout_seconds", default_timeout), f"{where}.timeout_seconds", 1, 120)

        max_latency = raw.get("max_latency_ms")
        if max_latency is not None:
            _number(max_latency, f"{where}.max_latency_ms", 1)

        verify_tls = _boolean(raw.get("verify_tls", True), f"{where}.verify_tls")

        normalised.append(
            {
                "name": name,
                "url": url,
                "method": method,
                "expected_status": list(statuses),
                "timeout_seconds": timeout,
                "max_latency_ms": max_latency,
                "verify_tls": verify_tls,
            }
        )
    http_cfg["targets"] = normalised


def _validate(cfg: dict[str, Any]) -> None:
    general = cfg["general"]
    _number(general["check_interval_seconds"], "general.check_interval_seconds", 5, 86400)
    _integer(general["history_retention_days"], "general.history_retention_days", 1, 3650)
    level = str(general["log_level"]).upper()
    if level not in VALID_LOG_LEVELS:
        raise ConfigError(f"'general.log_level' must be one of {', '.join(VALID_LOG_LEVELS)}.")
    general["log_level"] = level
    if not str(general["database_path"] or "").strip():
        raise ConfigError("'general.database_path' must not be empty.")
    general["host_label"] = str(general["host_label"] or "").strip() or socket.gethostname()

    system = cfg["system"]
    _boolean(system["enabled"], "system.enabled")
    for key in ("cpu_percent", "ram_percent", "disk_percent"):
        _number(system["thresholds"][key], f"system.thresholds.{key}", 1, 100)
    disk_path = str(system["disk_path"] or "").strip()
    if not disk_path:
        raise ConfigError("'system.disk_path' must not be empty.")
    system["disk_path"] = disk_path
    system["procfs_path"] = str(system["procfs_path"]).strip() if system["procfs_path"] else None

    _normalise_targets(cfg["http"])
    if not system["enabled"] and not cfg["http"]["targets"]:
        raise ConfigError("Nothing to monitor: enable 'system' or add at least one entry to 'http.targets'.")

    web_cfg = cfg["web"]
    if _boolean(web_cfg["enabled"], "web.enabled"):
        host = str(web_cfg["host"] or "").strip()
        if not host:
            raise ConfigError("'web.host' must not be empty (use 127.0.0.1 to keep the dashboard local).")
        web_cfg["host"] = host
        _integer(web_cfg["port"], "web.port", 1, 65535)
        _number(web_cfg["refresh_seconds"], "web.refresh_seconds", 2, 300)
        hosts = web_cfg["allowed_hosts"] or []
        if not isinstance(hosts, list) or not all(isinstance(item, str) for item in hosts):
            raise ConfigError("'web.allowed_hosts' must be a list of host names, e.g. [\"pulse.example.com\"].")
        web_cfg["allowed_hosts"] = hosts

    alerts = cfg["alerts"]
    _integer(alerts["failure_threshold"], "alerts.failure_threshold", 1, 100)
    _number(alerts["cooldown_seconds"], "alerts.cooldown_seconds", 60)
    _boolean(alerts["send_recovery"], "alerts.send_recovery")

    notifiers = cfg["notifiers"]
    retry = notifiers["retry"]
    _integer(retry["max_attempts"], "notifiers.retry.max_attempts", 1, 10)
    base = _number(retry["base_delay_seconds"], "notifiers.retry.base_delay_seconds", 0.1, 60)
    cap = _number(retry["max_delay_seconds"], "notifiers.retry.max_delay_seconds", 0.1, 600)
    if cap < base:
        raise ConfigError("'notifiers.retry.max_delay_seconds' must be >= 'base_delay_seconds'.")

    telegram = notifiers["telegram"]
    if _boolean(telegram["enabled"], "notifiers.telegram.enabled"):
        telegram["bot_token"] = _real_secret(telegram["bot_token"], "notifiers.telegram.bot_token")
        telegram["chat_id"] = _real_secret(telegram["chat_id"], "notifiers.telegram.chat_id")

    discord = notifiers["discord"]
    if _boolean(discord["enabled"], "notifiers.discord.enabled"):
        url = _real_secret(discord["webhook_url"], "notifiers.discord.webhook_url")
        if not url.startswith("https://") or "/api/webhooks/" not in url:
            raise ConfigError("'notifiers.discord.webhook_url' does not look like a Discord webhook URL.")
        discord["webhook_url"] = url


def load_config(path: Path) -> dict[str, Any]:
    """Read, merge with defaults, apply env overrides and validate the config."""
    if not path.is_file():
        raise ConfigError(f"Config file not found: {path}. Copy config.example.yaml to config.yaml first.")
    try:
        with path.open("r", encoding="utf-8") as handle:
            raw = yaml.safe_load(handle) or {}
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigError(f"Cannot read {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigError("The config file must contain a YAML mapping at the top level.")

    unknown = [str(key) for key in raw if key not in DEFAULT_CONFIG]
    if unknown:
        raise ConfigError(
            f"Unknown section(s): {', '.join(unknown)}. Valid sections: {', '.join(DEFAULT_CONFIG)}."
        )

    cfg = _deep_merge(copy.deepcopy(DEFAULT_CONFIG), raw)
    _check_shape(DEFAULT_CONFIG, cfg)
    _apply_env_overrides(cfg)
    _validate(cfg)
    return cfg


# --------------------------------------------------------------------------- #
# Logging (with secret redaction)
# --------------------------------------------------------------------------- #


class RedactingFormatter(logging.Formatter):
    """Formatter that masks secrets, including those inside tracebacks."""

    def __init__(self, fmt: str, secrets: list[str]) -> None:
        super().__init__(fmt)
        variants: set[str] = set()
        for secret in secrets:
            variants.add(secret)
            variants.add(quote(secret, safe=""))
        # Longest first so a long secret is masked before any shorter part of it.
        self._secrets = sorted((s for s in variants if len(s) >= 8), key=len, reverse=True)

    def format(self, record: logging.LogRecord) -> str:
        text = super().format(record)
        for secret in self._secrets:
            text = text.replace(secret, "***REDACTED***")
        return text


def _collect_secrets(cfg: dict[str, Any]) -> list[str]:
    notifiers = cfg["notifiers"]
    webhook = str(notifiers["discord"]["webhook_url"] or "")
    raw = [
        notifiers["telegram"]["bot_token"],
        webhook,
        webhook.rstrip("/").rsplit("/", 1)[-1] if webhook else "",  # the webhook token itself
    ]
    return [str(item) for item in raw if item]


def setup_logging(level: str, secrets: list[str]) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(
        RedactingFormatter("%(asctime)s | %(levelname)-8s | %(name)s | %(message)s", secrets)
    )
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(getattr(logging, level))
    logging.getLogger("aiohttp").setLevel(logging.WARNING)


# --------------------------------------------------------------------------- #
# Service
# --------------------------------------------------------------------------- #


class PulseService:
    """Owns the check loop, the alert pipeline and the shutdown sequence."""

    def __init__(
        self,
        cfg: dict[str, Any],
        stop_event: asyncio.Event,
        storage: Storage,
        notifier: Notifier,
        monitors: list[SystemMonitor | HttpMonitor],
    ) -> None:
        general = cfg["general"]
        alerts = cfg["alerts"]
        self._interval = float(general["check_interval_seconds"])
        self._retention_days = int(general["history_retention_days"])
        self._host_label = general["host_label"]
        self._policy = AlertPolicy(
            failure_threshold=int(alerts["failure_threshold"]),
            cooldown_seconds=float(alerts["cooldown_seconds"]),
            send_recovery=bool(alerts["send_recovery"]),
            retry_gap_seconds=RETRY_GAP_SECONDS,
        )
        self._stop = stop_event
        self._storage = storage
        self._notifier = notifier
        self._monitors = monitors
        self._tasks: set[asyncio.Task[None]] = set()
        self._inflight: set[str] = set()
        self._last_purge = float("-inf")

    async def run(self) -> None:
        LOGGER.info(
            "vps-pulse-monitor %s started | host=%s | interval=%ss | monitors=%s",
            __version__,
            self._host_label,
            self._interval,
            ", ".join(type(m).__name__ for m in self._monitors),
        )
        if not self._notifier.enabled:
            LOGGER.warning("No notifier is enabled: alerts will only be written to the log.")
        try:
            await self._loop()
        finally:
            await self._drain_pending()
            LOGGER.info("Shutdown complete.")

    # -- main loop --------------------------------------------------------- #

    async def _loop(self) -> None:
        loop = asyncio.get_running_loop()
        while not self._stop.is_set():
            started = loop.time()
            try:
                await self._cycle_or_stop()
            except Exception:  # noqa: BLE001 - the loop must survive any single bad cycle
                LOGGER.exception("Unexpected error during check cycle")
            if self._stop.is_set():
                break
            self._touch_heartbeat()
            delay = max(0.0, self._interval - (loop.time() - started))
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=delay)

    async def _cycle_or_stop(self) -> None:
        """Run one cycle, but abort it immediately if shutdown is requested."""
        cycle = asyncio.ensure_future(self._run_cycle())
        stopper = asyncio.ensure_future(self._stop.wait())
        try:
            await asyncio.wait({cycle, stopper}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in (cycle, stopper):
                if not task.done():
                    task.cancel()
            outcomes = await asyncio.gather(cycle, stopper, return_exceptions=True)
        error = outcomes[0]
        if isinstance(error, Exception):  # CancelledError is a BaseException, so it is skipped
            raise error

    async def _run_cycle(self) -> None:
        outcomes = await asyncio.gather(*(m.check() for m in self._monitors), return_exceptions=True)
        results: list[CheckResult] = []
        for monitor, outcome in zip(self._monitors, outcomes):
            if isinstance(outcome, BaseException):
                LOGGER.error("%s crashed: %r", type(monitor).__name__, outcome)
                continue
            results.extend(outcome)

        for result in results:
            self._log_result(result)
            try:
                event = await self._storage.record_and_evaluate(result, self._policy)
            except Exception:  # noqa: BLE001 - one bad row must not skip the other checks
                LOGGER.exception("Could not store result for %s", result.check_id)
                continue
            if event is not None:
                self._dispatch(event)

        await self._maybe_purge()

    @staticmethod
    def _log_result(result: CheckResult) -> None:
        if result.ok:
            LOGGER.debug("OK   %s - %s", result.check_id, result.detail)
        else:
            LOGGER.warning("FAIL %s - %s", result.check_id, result.detail)

    # -- alert pipeline ---------------------------------------------------- #

    def _dispatch(self, event: AlertEvent) -> None:
        """Send the alert in the background so a slow channel never blocks checks."""
        check_id = event.result.check_id
        if check_id in self._inflight:
            LOGGER.debug("Alert for %s is already being delivered; skipping duplicate.", check_id)
            return
        self._inflight.add(check_id)
        task = asyncio.create_task(self._deliver(event), name=f"alert:{check_id}")
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _deliver(self, event: AlertEvent) -> None:
        check_id = event.result.check_id
        try:
            if self._notifier.enabled:
                delivered = await self._notifier.send_alert(event)
            else:
                LOGGER.warning("ALERT %s %s - %s", event.kind, check_id, event.result.detail)
                delivered = True  # nothing to retry; let the cooldown apply

            if not delivered:
                LOGGER.error(
                    "Alert %s for %s could not be delivered; retrying in >= %.0fs.",
                    event.kind,
                    check_id,
                    self._policy.retry_gap_seconds,
                )
            elif event.kind != KIND_RECOVERED:
                await self._storage.mark_alert_sent(check_id, event.incident_started_at)
                LOGGER.info("Alert %s delivered for %s", event.kind, check_id)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            LOGGER.exception("Alert delivery crashed for %s", check_id)
        finally:
            self._inflight.discard(check_id)

    async def _drain_pending(self) -> None:
        """Give in-flight alerts a short grace period before closing resources."""
        if not self._tasks:
            return
        LOGGER.info(
            "Waiting up to %.0fs for %d pending alert(s)...", SHUTDOWN_GRACE_SECONDS, len(self._tasks)
        )
        _, pending = await asyncio.wait(set(self._tasks), timeout=SHUTDOWN_GRACE_SECONDS)
        for task in pending:
            task.cancel()
        if pending:
            LOGGER.warning("%d alert(s) were still unsent and have been cancelled.", len(pending))
            await asyncio.gather(*pending, return_exceptions=True)

    # -- housekeeping ------------------------------------------------------ #

    async def _maybe_purge(self) -> None:
        now = time.monotonic()
        if now - self._last_purge < PURGE_EVERY_SECONDS:
            return
        self._last_purge = now
        try:
            removed = await self._storage.purge_older_than(self._retention_days)
        except Exception:  # noqa: BLE001
            LOGGER.exception("History purge failed")
            return
        if removed:
            LOGGER.info("Purged %d history row(s) older than %d day(s).", removed, self._retention_days)

    def _touch_heartbeat(self) -> None:
        """Write 'healthy until <timestamp>' for the Docker HEALTHCHECK."""
        deadline = time.time() + max(self._interval * 3, 60.0)
        try:
            HEARTBEAT_PATH.write_text(str(deadline), encoding="utf-8")
        except OSError as exc:
            LOGGER.debug("Could not write heartbeat file: %s", exc)


# --------------------------------------------------------------------------- #
# Process wiring
# --------------------------------------------------------------------------- #


def _install_signal_handlers(loop: asyncio.AbstractEventLoop, stop: asyncio.Event) -> None:
    def request_stop(signame: str) -> None:
        if stop.is_set():
            LOGGER.warning("%s received again - shutdown already in progress.", signame)
            return
        LOGGER.info("Received %s - shutting down gracefully...", signame)
        stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, request_stop, sig.name)
        except NotImplementedError:  # Windows: fall back to the classic signal API
            signal.signal(
                sig,
                lambda signum, _frame: loop.call_soon_threadsafe(
                    request_stop, signal.Signals(signum).name
                ),
            )


def _build_monitors(cfg: dict[str, Any], session: aiohttp.ClientSession) -> list[SystemMonitor | HttpMonitor]:
    monitors: list[SystemMonitor | HttpMonitor] = []
    if cfg["system"]["enabled"]:
        monitors.append(SystemMonitor(cfg["system"]))
    if cfg["http"]["targets"]:
        monitors.append(HttpMonitor(session, cfg["http"]["targets"]))
    return monitors


async def _async_main(cfg: dict[str, Any]) -> None:
    stop = asyncio.Event()
    _install_signal_handlers(asyncio.get_running_loop(), stop)

    connector = aiohttp.TCPConnector(limit=50, ttl_dns_cache=300)
    timeout = aiohttp.ClientTimeout(total=30)
    headers = {"User-Agent": f"vps-pulse-monitor/{__version__}"}

    async with aiohttp.ClientSession(connector=connector, timeout=timeout, headers=headers) as session:
        storage = Storage(cfg["general"]["database_path"])
        await storage.open()
        dashboard: DashboardServer | None = None
        try:
            notifier = Notifier(session, cfg["notifiers"], host_label=cfg["general"]["host_label"])
            monitors = _build_monitors(cfg, session)
            if cfg["web"]["enabled"]:
                dashboard = DashboardServer(
                    cfg["web"],
                    storage,
                    checks=[info for monitor in monitors for info in monitor.catalog()],
                    host_label=cfg["general"]["host_label"],
                    interval=float(cfg["general"]["check_interval_seconds"]),
                    failure_threshold=int(cfg["alerts"]["failure_threshold"]),
                )
                await dashboard.start()  # a busy port is logged, never fatal
            service = PulseService(cfg, stop, storage, notifier, monitors)
            await service.run()
        finally:
            if dashboard is not None:
                try:
                    await dashboard.stop()
                except Exception:  # noqa: BLE001
                    LOGGER.exception("Dashboard did not stop cleanly")
            await storage.close()


def _parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="vps-pulse-monitor",
        description="Asynchronous VPS resource & HTTP uptime monitor with Telegram/Discord alerts.",
    )
    parser.add_argument(
        "-c",
        "--config",
        default=os.environ.get("PULSE_CONFIG", "config.yaml"),
        help="path to the YAML config file (default: config.yaml)",
    )
    parser.add_argument("--check-config", action="store_true", help="validate the config and exit")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        cfg = load_config(Path(args.config))
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    if args.check_config:
        print(f"Configuration OK ({args.config}).")
        return 0

    setup_logging(cfg["general"]["log_level"], _collect_secrets(cfg))
    try:
        asyncio.run(_async_main(cfg))
    except KeyboardInterrupt:
        LOGGER.info("Interrupted.")
    except Exception:  # noqa: BLE001
        LOGGER.critical("Fatal error - exiting.", exc_info=True)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
