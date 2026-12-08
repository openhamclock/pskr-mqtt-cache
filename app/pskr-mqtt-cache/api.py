"""
api.py — FastAPI HTTP API for pskr-mqtt-cache.

Copyright (C) 2026 Open HamClock Backend (OHB) Contributors
License: GNU Affero General Public License v3.0 (AGPLv3)
See LICENSE file or <https://www.gnu.org/licenses/agpl-3.0.html>

Endpoints:

  GET /spots
    Query parameters:
      bygrid  — sender Maidenhead grid prefix (e.g. EL97 or EL97ab)
      ofgrid  — receiver Maidenhead grid prefix
      maxage  — seconds back from now (default 900, max 86400)
    Returns: plain text CSV, one spot per line, same format as HamClock expects:
      flowStartSeconds,senderLocator,senderCallsign,receiverLocator,receiverCallsign,mode,frequency,sNR

  GET /status
    Returns JSON with service health, DB stats, and MQTT connection state.

  GET /docs
    Auto-generated FastAPI interactive docs (Swagger UI).
"""

import re
import time
import inspect
import logging
import threading
from collections import OrderedDict
from typing import Optional

from fastapi import FastAPI, Query, HTTPException, Request, Depends
from fastapi.responses import PlainTextResponse, JSONResponse

from .config import APIConfig
from .database import SpotDatabase

log = logging.getLogger(__name__)

# Module-level references set by main.py after construction
_db: SpotDatabase | None = None
_cfg: APIConfig | None   = None
_subscriber              = None   # SpotSubscriber — imported lazily to avoid circular

# Cache for expensive DB stats
_cached_db_stats = {"total": 0, "oldest": None, "newest": None, "timestamp": 0}
_CACHE_TTL_SEC   = 5 # Cache for 5 seconds

# ── /spots response cache ─────────────────────────────────────────────────────
# /status was already cached but /spots — the endpoint every HamClock actually
# polls — was not, so N clients asking the same question each did their own
# index lookup and row formatting. Individual queries are cheap (~1-2ms); this
# is about cutting redundant work at high client counts, not about slow SQL.
# Spot data only changes when the MQTT subscriber flushes (every 15s), so a TTL
# at or below that costs nothing in freshness.
_spots_cache: "OrderedDict[tuple, tuple[float, str]]" = OrderedDict()
_spots_cache_lock = threading.Lock()
# When a query fails, serve a cached answer up to this old rather than "no spots".
_STALE_MAX_SEC = 300


class _InflightQuery:
    """Singleflight slot so concurrent misses for the same key share one DB query."""
    def __init__(self) -> None:
        self.event = threading.Event()
        self.body: str | None = None
        self.error: BaseException | None = None


_spots_inflight: dict[tuple, _InflightQuery] = {}


def _spots_cache_get(key: tuple, ttl: int) -> str | None:
    now = time.time()
    with _spots_cache_lock:
        hit = _spots_cache.get(key)
        if hit is None:
            return None
        ts, body = hit
        if now - ts > ttl:
            return None   # keep it: it's the fallback if the next query fails
        _spots_cache.move_to_end(key)   # LRU touch
        return body


def _spots_cache_put(key: tuple, body: str, max_entries: int) -> None:
    with _spots_cache_lock:
        _spots_cache[key] = (time.time(), body)
        _spots_cache.move_to_end(key)
        while len(_spots_cache) > max_entries:
            _spots_cache.popitem(last=False)

GRID_RE = re.compile(r'^[A-Ra-r]{2}[0-9]{2}([A-Xa-x]{2})?$')

_fastapi_kwargs = (
    {"telemetry": {"logs": False, "tracing": False, "metrics": False}}
    if "telemetry" in inspect.signature(FastAPI.__init__).parameters
    else {}
)

app = FastAPI(
    title="pskr-mqtt-cache",
    description="PSKReporter MQTT spot cache — serves HamClock-compatible spot queries from a local SQLite database.",
    version="1.0.0",
    license_info={"name": "AGPLv3", "url": "https://www.gnu.org/licenses/agpl-3.0.html"},
    **_fastapi_kwargs,
)


def get_db() -> SpotDatabase:
    if _db is None:
        raise HTTPException(status_code=503, detail="Database not initialized")
    return _db


def check_api_key(request: Request):
    """Optional API key check. Disabled if api_key is empty in config."""
    if not _cfg or not _cfg.api_key:
        return
    key = request.headers.get("X-API-Key") or request.query_params.get("api_key")
    if key != _cfg.api_key:
        raise HTTPException(status_code=401, detail="Invalid or missing API key")


def valid_grid(g: str) -> bool:
    return bool(GRID_RE.match(g))


CALL_RE = re.compile(r'^[A-Z0-9/]{3,15}$')

def valid_call(c: str) -> bool:
    return bool(CALL_RE.match(c))


def _format_spots(
    db: SpotDatabase,
    bygrid: str,
    ofgrid: str,
    bycall: str,
    ofcall: str,
    maxage: int,
    cache_key: tuple,
    ttl: int,
    max_entries: int,
) -> str:
    """Query SQLite and format HamClock CSV body, falling back to stale cache on DB error."""
    # Mapping: based on fetchPSKReporter.pl, 'by' is sender, 'of' is receiver.
    rows = db.query_spots(
        bygrid=bygrid,
        ofgrid=ofgrid,
        bycall=bycall,
        ofcall=ofcall,
        maxage=maxage,
    )
    if rows is None:
        # An empty 200 here would be cached and tell every HamClock "no spots" for the whole TTL.
        stale = _spots_cache_get(cache_key, _STALE_MAX_SEC)
        if stale is not None:
            return stale
        raise HTTPException(status_code=503, detail="Spot database busy")

    # Optimization: Use positional indexing instead of column names.
    # sqlite3.Row access by name is slow in tight loops.
    # Order: t[0], s_grid[1], s_call[2], r_grid[3], r_call[4], mode[5], freq[6], snr[7]
    lines = [
        f"{r[0]},{r[1]},{r[2][:10]},{r[3]},{r[4][:10]},{r[5]},{r[6]},{r[7]}"
        for r in rows
    ]
    body = "\n".join(lines) + "\n" if lines else ""

    if ttl > 0:
        _spots_cache_put(cache_key, body, max_entries)

    return body


@app.get(
    "/spots",
    response_class=PlainTextResponse,
    summary="Query spots by grid prefix, callsign, and age",
    description="""
Returns spots in HamClock wire format (CSV, one spot per line):

    flowStartSeconds,senderLocator,senderCallsign,receiverLocator,receiverCallsign,mode,frequency,sNR

At least one of `bygrid`, `ofgrid`, `bycall`, or `ofcall` must be provided.
    """,
)
@app.get("/ham/HamClock/fetchPSKReporter.pl", response_class=PlainTextResponse, include_in_schema=False)
def get_spots(
    request: Request,
    bygrid: Optional[str] = Query(default=None, description="Sender grid prefix (e.g. EL97 or EL97ab)"),
    ofgrid: Optional[str] = Query(default=None, description="Receiver grid prefix (e.g. EL97 or EL97ab)"),
    bycall: Optional[str] = Query(default=None, description="Sender callsign (exact match, e.g. W4BLD)"),
    ofcall: Optional[str] = Query(default=None, description="Receiver callsign (exact match, e.g. KO4AQF)"),
    maxage: int           = Query(default=900, ge=60, le=86400, description="Seconds back from now (60–86400)"),
    db: SpotDatabase      = Depends(get_db),
    _auth                 = Depends(check_api_key),
):
    if not bygrid and not ofgrid and not bycall and not ofcall:
        raise HTTPException(status_code=400, detail="At least one of bygrid, ofgrid, bycall, or ofcall is required")

    if bygrid and not valid_grid(bygrid):
        raise HTTPException(status_code=400, detail=f"Invalid bygrid locator: {bygrid}")

    if ofgrid and not valid_grid(ofgrid):
        raise HTTPException(status_code=400, detail=f"Invalid ofgrid locator: {ofgrid}")

    if bycall:
        bycall = bycall.upper()
        if not valid_call(bycall):
            raise HTTPException(status_code=400, detail=f"Invalid bycall: {bycall}")

    if ofcall:
        ofcall = ofcall.upper()
        if not valid_call(ofcall):
            raise HTTPException(status_code=400, detail=f"Invalid ofcall: {ofcall}")

    # Normalize before building the cache key so EL97/el97 share one entry.
    bygrid = (bygrid or "").upper()
    ofgrid = (ofgrid or "").upper()
    bycall = bycall or ""
    ofcall = ofcall or ""

    ttl = _cfg.spots_cache_ttl_seconds if _cfg else 10
    max_entries = _cfg.spots_cache_max_entries if _cfg else 2048

    # Quantize maxage into TTL-sized buckets. Clients send arbitrary maxage
    # values; without this, near-identical requests each get their own cache
    # entry and the hit rate collapses.
    cache_key = (bygrid, ofgrid, bycall, ofcall,
                 maxage - (maxage % ttl) if ttl > 0 else maxage)

    if ttl <= 0:
        return PlainTextResponse(
            _format_spots(db, bygrid, ofgrid, bycall, ofcall, maxage, cache_key, ttl, max_entries)
        )

    flight: _InflightQuery | None = None
    is_leader = False
    now = time.time()
    with _spots_cache_lock:
        hit = _spots_cache.get(cache_key)
        if hit is not None and now - hit[0] <= ttl:
            _spots_cache.move_to_end(cache_key)
            return PlainTextResponse(hit[1])
        flight = _spots_inflight.get(cache_key)
        if flight is None:
            flight = _InflightQuery()
            _spots_inflight[cache_key] = flight
            is_leader = True

    if not is_leader:
        flight.event.wait()
        if flight.error is not None:
            raise flight.error
        return PlainTextResponse(flight.body or "")

    try:
        body = _format_spots(db, bygrid, ofgrid, bycall, ofcall, maxage, cache_key, ttl, max_entries)
        flight.body = body
        return PlainTextResponse(body)
    except BaseException as exc:
        flight.error = exc
        raise
    finally:
        with _spots_cache_lock:
            _spots_inflight.pop(cache_key, None)
        flight.event.set()


@app.get(
    "/status",
    summary="Service health and statistics",
)
def get_status(
    db: SpotDatabase = Depends(get_db),
    _auth            = Depends(check_api_key),
):
    global _cached_db_stats

    # Use cached stats if recent enough
    if (time.time() - _cached_db_stats["timestamp"]) > _CACHE_TTL_SEC:
        _cached_db_stats["total"]   = db.count()
        _cached_db_stats["oldest"], _cached_db_stats["newest"] = db.oldest_newest()
        _cached_db_stats["timestamp"] = time.time()

    total, oldest, newest = _cached_db_stats["total"], _cached_db_stats["oldest"], _cached_db_stats["newest"]

    status = {
        "status":       "ok",
        "db_spots":     total,
        "db_oldest_t":  oldest,
        "db_newest_t":  newest,
        "db_window_hours": round((newest - oldest) / 3600, 2) if oldest and newest else 0,
        "mqtt": {},
    }

    if _subscriber is not None:
        s = _subscriber.stats()
        status["mqtt"] = {
            "connected":      s["connected"],
            "spots_received": s["spots_received"],
            "spots_inserted": s["spots_inserted"],
            "last_spot_age_sec": round(time.time() - s["last_spot_time"], 1)
                                  if s["last_spot_time"] else None,
        }

    return JSONResponse(status)
