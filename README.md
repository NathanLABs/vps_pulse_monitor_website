<div align="center">

# 📡 vps-pulse-monitor

**Asynchronous VPS resource & HTTP uptime monitor with SQLite state persistence, Docker support, and instant Telegram/Discord alerts.**

![Python](https://img.shields.io/badge/python-3.10%2B-3776AB?logo=python&logoColor=white)
![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)
![Docker](https://img.shields.io/badge/docker-ready-2496ED?logo=docker&logoColor=white)
![asyncio](https://img.shields.io/badge/async-asyncio%20%2B%20aiohttp-blueviolet)
![SQLite](https://img.shields.io/badge/storage-SQLite-003B57?logo=sqlite&logoColor=white)

</div>

---

## Why this project?

Most monitoring stacks are heavy, and most "simple" scripts spam you with thousands of messages the moment a server goes down. **vps-pulse-monitor** is a single small service that watches your VPS and your websites, remembers what it already told you, and alerts you exactly when it matters.

## Features

- ⚡ **Fully asynchronous** – `asyncio` + `aiohttp`; every endpoint is checked concurrently with its own timeout, so one slow site never delays the others.
- 🖥️ **System metrics** – CPU, RAM and disk usage via `psutil`, each with its own threshold.
- 🌐 **HTTP uptime checks** – expected status codes, response latency and an optional latency limit per target.
- 📊 **Local web dashboard** – open `http://localhost:8787` to see every check live: status, current value, uptime and a chart of the last 1/6/24 hours. Read-only, no external resources, bound to `127.0.0.1` by default.
- 🔕 **Anti-spam alerting** – an alert fires only after *N* consecutive failures, repeats at most once per cooldown window, and ends with a single "recovered" message.
- 💾 **State survives restarts** – check history and alert state live in SQLite (`aiosqlite`), so a restart never re-sends old alerts.
- 📬 **Telegram & Discord** – non-blocking delivery with exponential backoff retry.
- 🛑 **Graceful shutdown** – handles `SIGINT`/`SIGTERM`: running checks are cancelled, pending alerts get a grace period, resources are closed cleanly.
- 🔐 **Secrets stay out of Git** – tokens can be supplied through environment variables, logs are redacted, placeholders are rejected at startup.
- 🐳 **Hardened Docker image** – multi-stage build, non-root user, read-only root filesystem, dropped capabilities, built-in healthcheck.

## Architecture

```mermaid
flowchart LR
    subgraph Loop["main.py - asyncio loop (every N seconds)"]
        C["Check cycle"]
    end
    C --> SM["SystemMonitor<br/>psutil: CPU / RAM / Disk"]
    C --> HM["HttpMonitor<br/>aiohttp: status + latency"]
    SM --> R("CheckResult")
    HM --> R
    R --> S[("SQLite<br/>history + alert state")]
    S --> W["Web dashboard<br/>http://localhost:8787"]
    S -- "AlertEvent: DOWN / STILL_DOWN / RECOVERED" --> N["Notifier<br/>exponential backoff"]
    N --> T["Telegram Bot API"]
    N --> D["Discord Webhook"]
```

### Alert lifecycle

| Step | What happens |
| ---- | ------------ |
| 1. A check fails | A failure counter in SQLite is incremented. Below `failure_threshold`, nothing is sent. |
| 2. Threshold reached | A 🔴 **DOWN** alert is sent. |
| 3. Still failing | A 🟠 **reminder** is sent at most once every `cooldown_seconds`. |
| 4. Check passes again | A 🟢 **RECOVERED** message with the downtime is sent (if `send_recovery` is on) and the state is reset. |
| Delivery fails | The notifier retries with exponential backoff. If every attempt fails, the alert is retried after 60 s, and the cooldown only starts after a *successful* delivery. |

### Project structure

```text
vps-pulse-monitor/
├── src/
│   ├── __init__.py
│   ├── main.py          # entry point, config, event loop, graceful shutdown
│   ├── monitor.py       # system metrics + HTTP health checks
│   ├── notifier.py      # Telegram / Discord delivery with retry
│   ├── storage.py       # SQLite history + alert cooldown state
│   ├── web.py           # local dashboard server + read-only JSON API
│   └── dashboard.html   # the dashboard page (single file, no external assets)
├── config.example.yaml  # configuration template (copy to config.yaml)
├── .env.example         # secrets template (copy to .env)
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── .gitignore
├── .dockerignore
├── LICENSE
└── README.md
```

## Installation

### Option A – Local (Python)

Requirements: Python 3.10 or newer.

```bash
git clone https://github.com/NathanLABs/vps-pulse-monitor.git
cd vps-pulse-monitor

python3 -m venv venv
source venv/bin/activate            # Windows: venv\Scripts\activate
pip install -r requirements.txt

cp config.example.yaml config.yaml  # then edit config.yaml
```

Provide your secrets as environment variables (recommended) and run:

```bash
export PULSE_TELEGRAM_BOT_TOKEN="123456:your-real-token"
export PULSE_TELEGRAM_CHAT_ID="123456789"

python -m src.main --check-config   # validate the configuration
python -m src.main                  # start monitoring (Ctrl+C to stop gracefully)
```

Then open **http://localhost:8787** in your browser to see the dashboard.

> Always start it with `python -m src.main` from the project root, not `python src/main.py`.

### Option B – Docker (recommended on a Linux VPS)

Requirements: Linux host, Docker Engine and Docker Compose v2.24+.

```bash
git clone https://github.com/NathanLABs/vps-pulse-monitor.git
cd vps-pulse-monitor

cp config.example.yaml config.yaml   # edit it: set enabled: true for the notifier(s) you use
cp .env.example .env                 # put your real tokens here

docker compose up -d --build
docker compose logs -f
docker compose ps                    # the status should become "healthy"
```

The dashboard is then available at **http://localhost:8787** on the VPS itself (see [Dashboard](#dashboard) to open it from your own computer).

> ⚠️ Create `config.yaml` **before** the first `docker compose up`. If the file does not exist, Docker creates an empty *directory* with that name and the container will fail to start.

Docker specifics:

- The host's `/` and `/proc` are mounted **read-only**, so the numbers describe your VPS and not the container. `PULSE_DISK_PATH` and `PULSE_PROCFS_PATH` are set for you in `docker-compose.yml`.
- The SQLite database is stored in the named volume `pulse-data`.
- This host-metrics setup targets Linux servers. On Docker Desktop (macOS/Windows) the `rslave` mount is not supported.

## Dashboard

Open **http://localhost:8787** while the monitor is running.

- One row per check: current status, the latest value, uptime over the last 24 hours and a chart for the last 1, 6 or 24 hours.
- The line at the top is a heartbeat: a normal rhythm when everything is fine, irregular when a check is failing, and flat when something is down.
- Red bands in a chart mark moments when a check failed. A dashed line marks the configured threshold or latency limit.
- The page refreshes itself (default every 5 s). Use **Pause updates** to freeze it.

### Viewing a remote VPS from your own computer

The dashboard only listens on the VPS's own `127.0.0.1`, so nobody else can open it. To see it on *your* `localhost`, create an SSH tunnel from your computer:

```bash
ssh -L 8787:127.0.0.1:8787 your-user@your-vps-ip
```

Keep that terminal open and browse to `http://localhost:8787`.

### API

The page is powered by a small, read-only JSON API that you can also use from scripts:

| Endpoint | Description |
| -------- | ----------- |
| `GET /api/status` | Latest state, value, detail and 24 h uptime of every check. |
| `GET /api/history?hours=1` | Chart data for the last 1, 6 or 24 hours. |
| `GET /healthz` | Returns `ok` while the dashboard is running. |

### Troubleshooting

- **"Dashboard could not start ... port already in use"** – another program uses port 8787. Change `web.port` in `config.yaml` (or set `PULSE_WEB_PORT`). Monitoring and alerts keep working meanwhile.
- **"Host header not allowed"** – you opened the dashboard through an address that is not on the allow-list (for example a domain name). Add it to `web.allowed_hosts`.
- **Do not expose it to the internet.** The dashboard has no login. If you really need remote access, use an SSH tunnel, a VPN, or a reverse proxy that adds authentication.

## Configuration

Copy `config.example.yaml` to `config.yaml`. Every key is optional and falls back to the default shown below.

| Section / key | Default | Description |
| ------------- | ------- | ----------- |
| `general.host_label` | hostname | Name shown in alerts. |
| `general.check_interval_seconds` | `30` | Seconds between check cycles (min. 5). |
| `general.log_level` | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`. |
| `general.database_path` | `data/pulse.db` | SQLite file location. |
| `general.history_retention_days` | `7` | Older history is purged automatically. |
| `system.enabled` | `true` | Toggle CPU/RAM/disk checks. |
| `system.disk_path` | `/` | Path whose disk usage is measured. |
| `system.thresholds.cpu_percent` / `ram_percent` / `disk_percent` | `90` | A check fails at or above this percentage. |
| `http.default_timeout_seconds` | `10` | Default timeout for HTTP targets. |
| `http.targets[].name` | – | Unique name (required). |
| `http.targets[].url` | – | `http://` or `https://` URL (required). |
| `http.targets[].method` | `GET` | `GET` or `HEAD`. |
| `http.targets[].expected_status` | `[200]` | Status codes that count as healthy. |
| `http.targets[].timeout_seconds` | default timeout | Per-target timeout. |
| `http.targets[].max_latency_ms` | none | Slower responses count as a failure. |
| `http.targets[].verify_tls` | `true` | Validate the TLS certificate. |
| `web.enabled` | `true` | Turn the local dashboard on or off. |
| `web.host` | `127.0.0.1` | Address to listen on. Keep `127.0.0.1` so only this machine can connect. |
| `web.port` | `8787` | Dashboard port. |
| `web.refresh_seconds` | `5` | How often the page asks for new data (2-300). |
| `web.allowed_hosts` | `[]` | Extra host names accepted in the address bar (for reverse proxies). `"*"` disables the check. |
| `alerts.failure_threshold` | `3` | Consecutive failures before the first alert. |
| `alerts.cooldown_seconds` | `1800` | Minimum time between reminders (min. 60). |
| `alerts.send_recovery` | `true` | Send a message when a problem is resolved. |
| `notifiers.retry.max_attempts` | `5` | Delivery attempts per alert. |
| `notifiers.retry.base_delay_seconds` | `1.0` | First retry delay; it doubles each attempt. |
| `notifiers.retry.max_delay_seconds` | `30.0` | Upper limit for the retry delay. |
| `notifiers.telegram.enabled` | `false` | Enable Telegram alerts. |
| `notifiers.discord.enabled` | `false` | Enable Discord alerts. |

### Environment variables

Environment variables override `config.yaml`. Use them for anything secret.

| Variable | Overrides |
| -------- | --------- |
| `PULSE_TELEGRAM_BOT_TOKEN` | `notifiers.telegram.bot_token` |
| `PULSE_TELEGRAM_CHAT_ID` | `notifiers.telegram.chat_id` |
| `PULSE_DISCORD_WEBHOOK_URL` | `notifiers.discord.webhook_url` |
| `PULSE_WEB_HOST` | `web.host` |
| `PULSE_WEB_PORT` | `web.port` |
| `PULSE_LOG_LEVEL` | `general.log_level` |
| `PULSE_DATABASE_PATH` | `general.database_path` |
| `PULSE_DISK_PATH` | `system.disk_path` |
| `PULSE_PROCFS_PATH` | `system.procfs_path` |
| `PULSE_CONFIG` | path of the config file (same as `--config`) |

### Getting your credentials

- **Telegram:** create a bot with [@BotFather](https://t.me/BotFather) to get the token, send your bot a message, then open `https://api.telegram.org/bot<TOKEN>/getUpdates` to read your `chat.id`.
- **Discord:** *Channel settings → Integrations → Webhooks → New Webhook → Copy Webhook URL*.

## Security notes

- `config.yaml`, `.env`, `*.db`, `*.sqlite` and `*.log` are listed in `.gitignore`; the repository only ships placeholders.
- Startup fails fast when an enabled notifier still contains a `YOUR_...` placeholder.
- The dashboard is read-only, listens on `127.0.0.1` only, rejects unknown `Host` headers (DNS-rebinding protection) and sends a strict Content-Security-Policy. In Docker the port is published as `127.0.0.1:8787` – never remove the `127.0.0.1:` part.
- Configured tokens and webhook URLs are masked in all log output, including tracebacks.
- The container runs as a non-root user with a read-only root filesystem, no Linux capabilities and `no-new-privileges`.
- Mounting the host's `/` read-only exposes host files (read-only) to the container. If that is too much for you, mount a single file instead – see the comment in `docker-compose.yml`.
- If you ever commit a token by accident, **revoke it immediately** (BotFather `/revoke`, or delete the Discord webhook). Removing it from Git history is not enough.

## Credits

Created by : @Nathan

## License

Released under the [MIT License](LICENSE).
