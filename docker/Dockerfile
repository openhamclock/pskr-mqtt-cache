# pskr-mqtt-cache Dockerfile
#
# Copyright (C) 2026 Open HamClock Backend (OHB) Contributors
# License: GNU Affero General Public License v3.0 (AGPLv3)
# See LICENSE or <https://www.gnu.org/licenses/agpl-3.0.html>
#
# Builds a self-contained pskr service compatible with HamClock's
# fetchPSKReporter wire protocol. 
#
# Build:
#   docker build -t pskr-mqtt-cache .
#
# Run:
#   docker run -p 5000:5000 pskr-mqtt-cache
#
# Test:
#   curl 'http://localhost:5000/spots?ofgrid=CM87'
#   curl 'http://localhost:5000/status'

# ── Stage 1: Build ────────────────────────────────────────────────────────────
# Install dependencies in a separate stage so build tools don't end up
# in the final image.
FROM debian:13-slim AS builder

WORKDIR /build

# Copy and install Python dependencies into a prefix we can copy over
COPY requirements.txt ./
COPY docker/package-list-support.txt ./
# Install build deps needed to compile any C extensions in requirements
RUN apt update && \
    apt install -y --no-install-recommends $(grep -v '^#' package-list-support.txt) && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* && \
    pip install --no-cache-dir --root-user-action=ignore --prefix=/install -r requirements.txt

# ── Stage 2: Runtime ──────────────────────────────────────────────────────────
FROM debian:13-slim AS runtime

WORKDIR /app

# Copy installed Python packages from builder
COPY --from=builder /install/ /usr/
COPY docker/package-list.txt ./

# Keep image up to date with latest Debian security patches at build time
RUN apt update && \
    apt upgrade -y && \
    apt install -y --no-install-recommends $(grep -v '^#' package-list.txt) && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

ARG GIT_VERSION

COPY app/pskr-mqtt-cache/ ./pskr_mqtt_cache/
COPY config.yaml.example /etc/pskr/config.yaml

# ── Non-root user ─────────────────────────────────────────────────────────────
# Never run as root inside the container
RUN groupadd --gid 1001 pskr && \
    useradd  --uid 1001 --gid pskr --no-create-home --shell /sbin/nologin pskr

# ── Directories ───────────────────────────────────────────────────────────────
# /data        — SQLite database (mount a named volume here)
# /etc/pskr    — config.yaml (mount or COPY at deploy time)
RUN mkdir -p /data /etc/pskr && \
    chown pskr:pskr /data /etc/pskr /etc/pskr/config.yaml && \
    echo $GIT_VERSION > /app/git.version

# ── Hardening ─────────────────────────────────────────────────────────────────
# Drop all capabilities — this service needs none
# (set in your compose/pod spec: cap_drop: [ALL])
#
# Read-only root filesystem friendly — only /data needs to be writable
# (set in your compose/pod spec: read_only: true)

USER pskr

# ── Runtime config ────────────────────────────────────────────────────────────
# Override database path to use the /data volume
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

EXPOSE 5000

VOLUME ["/data"]

HEALTHCHECK --interval=60s --timeout=10s --start-period=15s --retries=3 \
    CMD python3 -c "import urllib.request; urllib.request.urlopen('http://localhost:5000/status')" || exit 1

CMD ["python3", "-m", "pskr_mqtt_cache", "--config", "/etc/pskr/config.yaml"]
