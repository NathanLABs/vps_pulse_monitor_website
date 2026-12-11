# syntax=docker/dockerfile:1
# vps-pulse-monitor - Created by : @Nathan

# --------------------------------------------------------------------------
# Stage 1: build an isolated virtualenv with the dependencies
# --------------------------------------------------------------------------
FROM python:3.12-slim AS builder

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /build
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY requirements.txt .
RUN pip install -r requirements.txt

# --------------------------------------------------------------------------
# Stage 2: small runtime image, no build tools, non-root user
# --------------------------------------------------------------------------
FROM python:3.12-slim AS runtime

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PATH="/opt/venv/bin:$PATH" \
    PULSE_DATABASE_PATH=/data/pulse.db

RUN groupadd --system --gid 10001 pulse \
 && useradd --system --uid 10001 --gid pulse --no-create-home --shell /usr/sbin/nologin pulse \
 && mkdir -p /app /data \
 && chown pulse:pulse /data

COPY --from=builder /opt/venv /opt/venv

WORKDIR /app
# Only the source code is copied: config.yaml and .env are NEVER baked into the image.
COPY src/ ./src/

USER pulse
VOLUME ["/data"]
EXPOSE 8787

# The app writes "healthy until <timestamp>" to /tmp/pulse_heartbeat after every cycle.
HEALTHCHECK --interval=60s --timeout=5s --start-period=45s --retries=3 \
    CMD ["python", "-c", "import sys, time; sys.exit(0 if time.time() < float(open('/tmp/pulse_heartbeat').read()) else 1)"]

STOPSIGNAL SIGTERM
CMD ["python", "-m", "src.main", "--config", "/app/config.yaml"]
