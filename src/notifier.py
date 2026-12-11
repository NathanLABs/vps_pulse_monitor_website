"""Alert delivery to Telegram (Bot API) and Discord (webhook).

* Fully asynchronous (aiohttp) -- a slow channel never blocks the check loop.
* Exponential backoff with jitter for network errors, 5xx and 429 responses.
* Permanent client errors (wrong token, wrong chat id, deleted webhook) are NOT
  retried: retrying cannot fix them.
* Secrets are never written to the log by this module.

Created by : @Nathan
"""

from __future__ import annotations

import asyncio
import json
import logging
import random
from datetime import datetime, timezone
from typing import Any, Callable

import aiohttp

from src.storage import KIND_DOWN, KIND_RECOVERED, KIND_STILL_DOWN, AlertEvent

LOGGER = logging.getLogger("pulse.notifier")

REQUEST_TIMEOUT_SECONDS = 10.0
MAX_RATE_LIMIT_WAIT_SECONDS = 60.0
TELEGRAM_MAX_CHARS = 4000  # hard limit of the API is 4096
DISCORD_MAX_CHARS = 1900  # hard limit of the API is 2000

_HEADERS = {
    KIND_DOWN: "🔴 DOWN",
    KIND_STILL_DOWN: "🟠 STILL DOWN",
    KIND_RECOVERED: "🟢 RECOVERED",
}


# --------------------------------------------------------------------------- #
# Message formatting
# --------------------------------------------------------------------------- #


def format_duration(seconds: float | None) -> str:
    """1h 05m 03s style text for a duration in seconds."""
    if seconds is None:
        return "unknown"
    total = max(int(seconds), 0)
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    if hours:
        return f"{hours}h {minutes:02d}m {secs:02d}s"
    if minutes:
        return f"{minutes}m {secs:02d}s"
    return f"{secs}s"


def format_alert(event: AlertEvent, host_label: str) -> str:
    """Plain-text alert (no markup, so nothing needs escaping)."""
    result = event.result
    header = _HEADERS.get(event.kind, event.kind)
    started = datetime.fromtimestamp(event.incident_started_at, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    lines = [f"{header} - {host_label}", result.name, result.detail]
    if event.kind == KIND_RECOVERED:
        lines.append(f"Downtime: {format_duration(event.downtime_seconds)}")
        lines.append(f"Incident started: {started}")
    else:
        lines.append(f"Failed checks in a row: {event.consecutive_failures}")
        lines.append(f"Down for: {format_duration(event.downtime_seconds)}")
        lines.append(f"Incident started: {started}")
    return "\n".join(lines)


# --------------------------------------------------------------------------- #
# Notifier
# --------------------------------------------------------------------------- #

PayloadBuilder = Callable[[str], "dict[str, Any]"]


class Notifier:
    """Sends alerts to every enabled channel concurrently."""

    def __init__(self, session: aiohttp.ClientSession, notifiers_cfg: dict[str, Any], host_label: str) -> None:
        self._session = session
        self._host_label = host_label

        retry = notifiers_cfg["retry"]
        self._max_attempts = int(retry["max_attempts"])
        self._base_delay = float(retry["base_delay_seconds"])
        self._max_delay = float(retry["max_delay_seconds"])

        # Each channel: (label, url, payload builder). The label is used in logs
        # instead of the URL, because the URL contains the secret token.
        self._channels: list[tuple[str, str, PayloadBuilder]] = []

        telegram = notifiers_cfg["telegram"]
        if telegram["enabled"]:
            token = str(telegram["bot_token"])
            self._channels.append(
                (
                    "telegram",
                    f"https://api.telegram.org/bot{token}/sendMessage",
                    self._telegram_payload(str(telegram["chat_id"])),
                )
            )

        discord = notifiers_cfg["discord"]
        if discord["enabled"]:
            self._channels.append(("discord", str(discord["webhook_url"]), self._discord_payload))

    @property
    def enabled(self) -> bool:
        return bool(self._channels)

    async def send_alert(self, event: AlertEvent) -> bool:
        """Deliver an alert. Returns True if at least one channel accepted it."""
        if not self._channels:
            return False

        text = format_alert(event, self._host_label)
        outcomes = await asyncio.gather(
            *(self._post_with_retry(label, url, build(text)) for label, url, build in self._channels),
            return_exceptions=True,
        )

        delivered = False
        for (label, _url, _build), outcome in zip(self._channels, outcomes):
            if isinstance(outcome, BaseException):
                LOGGER.error("%s: unexpected failure: %s", label, type(outcome).__name__)
            elif outcome:
                delivered = True
        return delivered

    # -- payloads ---------------------------------------------------------- #

    @staticmethod
    def _telegram_payload(chat_id: str) -> PayloadBuilder:
        def build(text: str) -> dict[str, Any]:
            return {"chat_id": chat_id, "text": text[:TELEGRAM_MAX_CHARS], "disable_web_page_preview": True}

        return build

    @staticmethod
    def _discord_payload(text: str) -> dict[str, Any]:
        # allowed_mentions.parse = [] stops any text from pinging @everyone or roles.
        return {"content": text[:DISCORD_MAX_CHARS], "allowed_mentions": {"parse": []}}

    # -- delivery with retry ----------------------------------------------- #

    async def _post_with_retry(self, label: str, url: str, payload: dict[str, Any]) -> bool:
        delay = self._base_delay
        for attempt in range(1, self._max_attempts + 1):
            retry_after: float | None = None
            try:
                async with self._session.post(
                    url,
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=REQUEST_TIMEOUT_SECONDS),
                ) as response:
                    if 200 <= response.status < 300:
                        LOGGER.debug("%s: delivered on attempt %d", label, attempt)
                        return True

                    body = await response.text()
                    if response.status == 429:
                        retry_after = self._read_retry_after(response, body)
                        LOGGER.warning("%s: rate limited (attempt %d/%d)", label, attempt, self._max_attempts)
                    elif response.status >= 500 or response.status == 408:
                        LOGGER.warning(
                            "%s: server error HTTP %d (attempt %d/%d)",
                            label,
                            response.status,
                            attempt,
                            self._max_attempts,
                        )
                    else:
                        # 400/401/403/404 ... : the configuration is wrong; retrying is pointless.
                        LOGGER.error(
                            "%s: rejected with HTTP %d - check your token / chat id / webhook. Response: %s",
                            label,
                            response.status,
                            " ".join(body.split())[:200],
                        )
                        return False
            except asyncio.TimeoutError:
                LOGGER.warning("%s: timeout (attempt %d/%d)", label, attempt, self._max_attempts)
            except aiohttp.ClientError as exc:
                # Only the class name is logged: exception text can contain the URL (= the secret).
                LOGGER.warning(
                    "%s: network error %s (attempt %d/%d)", label, type(exc).__name__, attempt, self._max_attempts
                )

            if attempt == self._max_attempts:
                break

            wait = min(delay, self._max_delay)
            if retry_after is not None:
                wait = max(wait, min(retry_after, MAX_RATE_LIMIT_WAIT_SECONDS))
            wait *= 1 + random.random() * 0.2  # jitter: avoid retrying in lock-step
            LOGGER.debug("%s: retrying in %.1fs", label, wait)
            await asyncio.sleep(wait)
            delay *= 2  # exponential backoff

        LOGGER.error("%s: giving up after %d attempt(s)", label, self._max_attempts)
        return False

    @staticmethod
    def _read_retry_after(response: aiohttp.ClientResponse, body: str) -> float | None:
        """Seconds the server asks us to wait (header first, then the JSON body)."""
        header = response.headers.get("Retry-After")
        if header:
            try:
                return max(float(header), 0.0)
            except ValueError:
                pass
        try:
            data = json.loads(body)
        except ValueError:
            return None
        if not isinstance(data, dict):
            return None
        candidates = [data.get("retry_after"), (data.get("parameters") or {}).get("retry_after")]
        for value in candidates:
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                return max(float(value), 0.0)
        return None
