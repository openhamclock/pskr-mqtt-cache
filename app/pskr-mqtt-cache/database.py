"""
database.py — SQLite database layer for pskr-mqtt-cache.

Copyright (C) 2026 Open HamClock Backend (OHB) Contributors
License: GNU Affero General Public License v3.0 (AGPLv3)
See LICENSE file or <https://www.gnu.org/licenses/agpl-3.0.html>

Schema mirrors the PSKReporter receptionReport fields needed by HamClock.
WAL mode allows concurrent reads from the FastAPI layer while the MQTT
subscriber is continuously writing.

Connection model
----------------
Reads come from a FIXED-SIZE pool of connections (read_pool_size). Writes all
go through ONE dedicated connection guarded by a lock.

This replaces the previous thread-local scheme, where every thread that ever
touched the DB lazily opened its own connection and kept it forever. Because
the API's sync endpoints run on Starlette's thread pool, connection count grew
with request concurrency — and each connection carried its own mmap_size and
cache_size reservation, so thread growth showed up as multi-gigabyte VIRT
growth and runaway CPU. A bounded pool makes connection count independent of
load.
"""

import time
import queue
import logging
import sqlite3
import threading
from pathlib import Path
from contextlib import contextmanager

from .config import DatabaseConfig

log = logging.getLogger(__name__)

# Escalate PASSIVE -> TRUNCATE when WAL exceeds ~100 MB (at 4 KB/page) so a
# pinned reader cannot let the WAL snowball to hundreds of thousands of pages.
_WAL_ESCALATE_PAGES = 25000
# TRUNCATE holds the write lock while it waits for readers, stalling ingest: cap the wait,
# and after a timeout don't try again for a while.
_TRUNCATE_TIMEOUT_MS = 10000
_ESCALATE_COOLDOWN_SEC = 300




class SpotDatabase:
    def __init__(self, cfg: DatabaseConfig):
        self.path = cfg.path
        self.max_age_sec = cfg.max_age_hours * 3600
        self.prune_interval_sec = cfg.prune_interval_minutes * 60
        self.cache_size_kb = cfg.cache_size_mb * 1024
        self.mmap_size_bytes = cfg.mmap_size_mb * 1024 * 1024
        self.read_pool_size = max(1, cfg.read_pool_size)
        self._escalate_blocked_until = 0.0   # guarded by _write_lock
        self._inflight: dict = {}            # read conn -> (start, label), for checkpoint logs
        self._inflight_lock = threading.Lock()
        self._last_slow_log = 0.0

        # Ensure parent directory exists
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)

        # Drop pre-grid4 DBs cleanly before connecting so startup never stalls rebuilding indexes.
        self._reset_legacy_db_if_needed()

        # ── Single dedicated writer ───────────────────────────────────────────
        # All INSERT/DELETE/checkpoint/vacuum traffic serializes through this
        # one connection. SQLite only permits one writer at a time anyway, so
        # a pool of writers would just contend on the same lock.
        self._write_lock = threading.Lock()
        self._write_db = self._connect()

        # Initialize schema on startup
        self._init_schema(self._write_db)

        # ── Bounded read pool ─────────────────────────────────────────────────
        # LIFO so hot connections stay hot and idle ones stay cold.
        self._read_pool: queue.LifoQueue = queue.LifoQueue(maxsize=self.read_pool_size)
        for _ in range(self.read_pool_size):
            self._read_pool.put(self._connect())

        log.info("Database initialized: %s (read_pool=%d, mmap=%dMB, cache=%dMB)",
                 self.path, self.read_pool_size,
                 self.mmap_size_bytes // (1024 * 1024), self.cache_size_kb // 1024)

    def _reset_legacy_db_if_needed(self) -> None:
        """Delete pre-grid4 DB files before connecting so _init_schema recreates them cleanly."""
        if self.path == ":memory:" or not Path(self.path).exists():
            return
        check = sqlite3.connect(self.path, timeout=30)
        try:
            has_spots = check.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='spots'"
            ).fetchone()
            has_grid4 = check.execute(
                "SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_r_grid4_t'"
            ).fetchone()
        finally:
            check.close()
        if has_spots and not has_grid4:
            log.warning("Legacy DB schema detected (missing idx_r_grid4_t); removing %s* to rebuild cleanly.", self.path)
            for suffix in ("", "-wal", "-shm"):
                Path(f"{self.path}{suffix}").unlink(missing_ok=True)

    def _connect(self) -> sqlite3.Connection:
        """Create a new SQLite connection with optimal settings."""
        db = sqlite3.connect(self.path, timeout=30, check_same_thread=False)
        db.row_factory = sqlite3.Row

        # WAL: concurrent readers don't block on writer
        db.execute("PRAGMA journal_mode=WAL")

        # NORMAL sync is safe with WAL and much faster than FULL
        db.execute("PRAGMA synchronous=NORMAL")

        # CRITICAL: This allows LIKE 'ABC%' to use indexes.
        # Since we store data in UPPER case, this makes grid queries
        # O(log N) instead of O(N).
        db.execute("PRAGMA case_sensitive_like = ON")

        db.execute("PRAGMA temp_store=MEMORY")

        # NOTE: cache_size and mmap_size are PER CONNECTION, not per process.
        # They are now sized on the assumption that read_pool_size + 1
        # connections exist simultaneously. Multiply before raising either.
        db.execute(f"PRAGMA cache_size=-{self.cache_size_kb}")

        # Allow readers to proceed even during writes
        db.execute("PRAGMA read_uncommitted=0")

        # Force the WAL to truncate to 4MB after a successful checkpoint
        db.execute("PRAGMA journal_size_limit = 4194304")

        # Memory-mapped I/O reduces CPU spent on I/O, but each connection
        # reserves this much address space. Keep it modest now that the pool
        # is fixed-size; total reservation is (read_pool_size + 1) * mmap_size.
        db.execute(f"PRAGMA mmap_size={self.mmap_size_bytes}")

        return db

    @contextmanager
    def _read_conn(self, label: str = "read"):
        """Borrow a connection from the bounded read pool with a timeout, always return it."""
        t_wait = time.monotonic()
        try:
            db = self._read_pool.get(timeout=5.0)
        except queue.Empty:
            log.error("Read pool connection timeout (5.0s)")
            raise RuntimeError("Database read pool busy — connection request timed out")

        t_start = time.monotonic()
        with self._inflight_lock:
            self._inflight[db] = (t_start, label)
        try:
            yield db
        finally:
            with self._inflight_lock:
                del self._inflight[db]
            # Always end any read snapshot before returning to the LIFO pool.
            try:
                db.rollback()
            except Exception:
                pass
            self._read_pool.put(db)
            waited, held = t_start - t_wait, time.monotonic() - t_start
            # At most one line per 10s: a snowball can produce hundreds of slow reads a minute.
            if (waited > 1.0 or held > 1.5) and t_start - self._last_slow_log > 10:
                self._last_slow_log = t_start
                log.warning("Slow read (%s): waited %.2fs for a pool connection, held it %.2fs",
                            label, waited, held)

    def _reader_snapshot(self) -> str:
        """Reads in flight right now, for checkpoint log lines."""
        with self._inflight_lock:
            reads = list(self._inflight.values())
        if not reads:
            return "reads_in_flight=0"
        start, label = min(reads)
        return f"reads_in_flight={len(reads)} oldest_read={time.monotonic() - start:.1f}s ({label})"

    @contextmanager
    def _write_conn(self):
        """Exclusive access to the single writer connection."""
        with self._write_lock:
            try:
                yield self._write_db
            except Exception:
                self._write_db.rollback()
                raise

    def _init_schema(self, db: sqlite3.Connection):
        db.execute("""
            CREATE TABLE IF NOT EXISTS spots (
                sq      INTEGER,                -- PSKReporter sequence number (may be absent)
                t       INTEGER NOT NULL,       -- t_tx (normalized transmission start time)
                s_grid  TEXT    NOT NULL DEFAULT '',
                s_call  TEXT    NOT NULL DEFAULT '',
                r_grid  TEXT    NOT NULL DEFAULT '',
                r_call  TEXT    NOT NULL DEFAULT '',
                mode    TEXT    NOT NULL DEFAULT '',
                freq    INTEGER NOT NULL DEFAULT 0,
                snr     INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (t, s_call, r_call, freq)
            )
        """)

        # Composite indexes: filter by grid/call AND time in a single pass.
        # These are significantly more efficient for the HamClock query pattern.
        # Equality on the 4-char grid lets t narrow the scan; a LIKE prefix is a range and can't.
        # On an existing large database, build these live before deploying: here they block API startup.
        db.execute("CREATE INDEX IF NOT EXISTS idx_r_grid4_t ON spots(substr(r_grid,1,4), t)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_s_grid4_t ON spots(substr(s_grid,1,4), t)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_r_call_t ON spots(r_call, t)")
        db.execute("CREATE INDEX IF NOT EXISTS idx_s_call_t ON spots(s_call, t)")

        # Standalone index for the Pruner
        db.execute("CREATE INDEX IF NOT EXISTS idx_t ON spots(t)")
        db.commit()

        # Enable incremental auto_vacuum so freed pages can be reclaimed
        # without a full VACUUM. Doesn't seem to take before table creation
        # but with a manual VACUUM it will take.
        # Only once: a full VACUUM of a large database delays API startup by minutes.
        if db.execute("PRAGMA auto_vacuum").fetchone()[0] != 2:  # 2 = INCREMENTAL
            db.execute("PRAGMA auto_vacuum = INCREMENTAL")
            db.execute("VACUUM")
            db.commit()

    def insert_spot(self, spot: dict) -> bool:
        """
        Insert a single spot. Returns True if inserted, False if duplicate.
        Uses INSERT OR IGNORE so duplicates (same t/s_call/r_call/freq) are dropped.
        sq is optional — not all MQTT messages include it.
        """
        try:
            # Use t (decode time) — consistent with CSI behavior
            # Fall back to t_tx if t is absent
            t = spot.get("t") or spot.get("t_tx")
            if t is None:
                return False   # timestamp is mandatory — skip silently

            sq   = spot.get("sq")
            freq = spot.get("f")
            snr  = spot.get("rp")
            sl   = spot.get("sl") or ""
            rl   = spot.get("rl") or ""

            # Normalize mode and callsigns — prevents dedup failures from case/whitespace
            mode = (spot.get("md") or "").strip().upper()
            sc   = (spot.get("sc") or "").strip().upper()
            rc   = (spot.get("rc") or "").strip().upper()

            with self._write_conn() as db:
                db.execute("BEGIN IMMEDIATE")
                cur = db.execute("""
                    INSERT OR IGNORE INTO spots
                        (sq, t, s_grid, s_call, r_grid, r_call, mode, freq, snr)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, (
                    int(sq)   if sq   is not None else None,
                    int(t),
                    sl[:6].upper(),
                    sc,
                    rl[:6].upper(),
                    rc,
                    mode,
                    int(freq) if freq is not None else 0,
                    int(snr)  if snr  is not None else 0,
                ))
                db.commit()
                return cur.rowcount > 0
        except Exception as exc:
            log.error("Insert error: %s  spot=%s", exc, spot)
            return False

    def insert_batch(self, spots: list[dict]) -> int:
        """
        Bulk insert a list of spot dicts. Returns number of rows inserted.
        More efficient than individual inserts for batch backfill.
        """
        if not spots:
            return 0
        rows = []
        for spot in spots:
            try:
                sq   = spot.get("sq")
                t    = spot.get("t") or spot.get("t_tx")
                if t is None:
                    continue
                freq = spot.get("f")
                snr  = spot.get("rp")
                sl   = spot.get("sl") or ""
                rl   = spot.get("rl") or ""

                # Normalize mode and callsigns
                mode = (spot.get("md") or "").strip().upper()
                sc   = (spot.get("sc") or "").strip().upper()
                rc   = (spot.get("rc") or "").strip().upper()

                rows.append((
                    int(sq)   if sq   is not None else None,
                    int(t),
                    sl[:6].upper(),
                    sc,
                    rl[:6].upper(),
                    rc,
                    mode,
                    int(freq) if freq is not None else 0,
                    int(snr)  if snr  is not None else 0,
                ))
            except (KeyError, ValueError, TypeError):
                continue

        try:
            with self._write_conn() as db:
                db.execute("BEGIN IMMEDIATE")
                cur = db.executemany("""
                    INSERT OR IGNORE INTO spots
                        (sq, t, s_grid, s_call, r_grid, r_call, mode, freq, snr)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, rows)
                db.commit()
                return cur.rowcount
        except Exception as exc:
            log.error("Batch insert error: %s", exc)
            return 0

    def checkpoint(self) -> int:
        """
        Run a PASSIVE WAL checkpoint, escalating to TRUNCATE if the WAL grows
        past _WAL_ESCALATE_PAGES (~100 MB) because overlapping readers prevented
        PASSIVE from resetting it. TRUNCATE's wait is capped; after it times
        out, escalation pauses for _ESCALATE_COOLDOWN_SEC.
        """
        try:
            with self._write_conn() as db:
                readers = self._reader_snapshot()
                t0 = time.monotonic()
                res = db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
                if not res:
                    return 0
                busy, wal_pages, checkpointed = res[0], res[1], res[2]
                if wal_pages > 0 or checkpointed > 0 or busy:
                    log.info("Checkpointed WAL (PASSIVE): busy=%d log=%d checkpointed=%d took=%.2fs %s",
                             busy, wal_pages, checkpointed, time.monotonic() - t0, readers)
                if wal_pages > _WAL_ESCALATE_PAGES and time.monotonic() >= self._escalate_blocked_until:
                    log.warning("WAL size (%d pages) exceeded %d; escalating to TRUNCATE checkpoint.",
                                wal_pages, _WAL_ESCALATE_PAGES)
                    prev_timeout = db.execute("PRAGMA busy_timeout").fetchone()[0]
                    db.execute(f"PRAGMA busy_timeout={_TRUNCATE_TIMEOUT_MS}")
                    t0 = time.monotonic()
                    try:
                        res = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                    finally:
                        db.execute(f"PRAGMA busy_timeout={prev_timeout}")
                    if res:
                        busy, wal_pages, checkpointed = res[0], res[1], res[2]
                        log.info("Checkpointed WAL (TRUNCATE): busy=%d log=%d checkpointed=%d took=%.2fs %s",
                                 busy, wal_pages, checkpointed, time.monotonic() - t0, readers)
                        if busy:
                            self._escalate_blocked_until = time.monotonic() + _ESCALATE_COOLDOWN_SEC
                            log.warning("TRUNCATE timed out; not escalating again for %ds", _ESCALATE_COOLDOWN_SEC)
                return checkpointed
        except Exception as exc:
            log.error("Checkpoint error: %s", exc)
            return 0

    def prune(self) -> int:
        """Delete spots older than max_age_sec in batches to avoid long write locks."""
        cutoff = int(time.time()) - self.max_age_sec
        total = 0
        batch_size = 10000
        try:
            while True:
                with self._write_conn() as db:
                    db.execute("BEGIN IMMEDIATE")
                    cur = db.execute(
                        "DELETE FROM spots WHERE t < ? ORDER BY t ASC LIMIT ?",
                        (cutoff, batch_size)
                    )
                    db.commit()
                    count = cur.rowcount
                    total += count
                    if count < batch_size:
                        break
                # Brief pause between batches to yield to MQTT writer
                time.sleep(0.05)
            if total:
                log.info("Pruned %d spots older than %dh", total, self.max_age_sec // 3600)
                # This is now just a top-up — the Checkpointer thread already
                # keeps the WAL small on its own short cadence, so this call
                # should normally have little left to do.
                self.checkpoint()
            return total
        except Exception as exc:
            log.error("Prune error: %s", exc)
            return 0

    def query_spots(self, bygrid: str = "", ofgrid: str = "",
                    bycall: str = "", ofcall: str = "",
                    maxage: int = 900) -> str | None:
        """
        Query spots by grid prefix, callsign, and maxage.

        ofgrid  — sender grid prefix (4 or 6 chars)
        bygrid  — receiver grid prefix (4 or 6 chars)
        ofcall  — sender callsign exact match (s_call = ?)
        bycall  — receiver callsign exact match (r_call = ?)
        maxage  — seconds back from now

        Returns the HamClock CSV body, newest first, one line per spot:
        t,s_grid,s_call[:10],r_grid,r_call[:10],mode,freq,snr ("" if none),
        or None if the query failed (not the same as "no spots").
        """
        cutoff = int(time.time()) - maxage

        sql = """
            SELECT t || ',' || s_grid || ',' || substr(s_call,1,10) || ',' || r_grid || ','
                   || substr(r_call,1,10) || ',' || mode || ',' || freq || ',' || snr AS line
            FROM spots
            WHERE t >= ?
        """
        params = [cutoff]

        if ofgrid:
            sql += " AND substr(s_grid,1,4) = ?"
            params.append(ofgrid[:4].upper())
            if len(ofgrid) > 4:
                sql += " AND s_grid LIKE ?"
                params.append(ofgrid.upper() + "%")

        if bygrid:
            sql += " AND substr(r_grid,1,4) = ?"
            params.append(bygrid[:4].upper())
            if len(bygrid) > 4:
                sql += " AND r_grid LIKE ?"
                params.append(bygrid.upper() + "%")

        if ofcall:
            sql += " AND s_call = ?"
            params.append(ofcall.upper())

        if bycall:
            sql += " AND r_call = ?"
            params.append(bycall.upper())

        sql += " ORDER BY t DESC"
        # SQLite builds the whole body and returns one row. Fetching and formatting per row in
        # Python passes the GIL back and forth on every row, so concurrent big requests serialize
        # (8 at once: 2.84s each vs 0.05s alone).
        # shortcut: relies on group_concat seeing rows in the subquery's order (true in SQLite, not
        # documented); if that ever breaks, use group_concat(line, char(10) ORDER BY t DESC), 3.44+, ~2x slower.
        sql = f"SELECT group_concat(line, char(10)) FROM ({sql})"

        fields = [k for k, v in (("bygrid", bygrid), ("ofgrid", ofgrid), ("bycall", bycall), ("ofcall", ofcall)) if v]
        label = f"spots fields={','.join(fields)} maxage={maxage}"
        try:
            with self._read_conn(label) as db:
                body = db.execute(sql, params).fetchone()[0]
                return body + "\n" if body else ""
        except Exception as exc:
            log.error("Query error: %s", exc)
            return None

    def incremental_vacuum(self, pages: int = 0) -> None:
        """Reclaim up to `pages` freed pages from the database file.
        Called after pruning to gradually shrink the file without downtime."""
        try:
            with self._write_conn() as db:
                before = db.execute("PRAGMA freelist_count;").fetchone()[0]
                if before == 0:
                    return

                # incremental_vacuum must be run outside a transaction.
                # Setting isolation_level to None enables autocommit mode.
                original_isolation_level = db.isolation_level
                db.isolation_level = None
                try:
                    # When pages is 0 (the default), it would vacuum all
                    # free pages. But we know it's just going to create more
                    # so let's just vacuum half.
                    if pages == 0:
                        some_pages = before // 2 # less aggressively clean
                        vacuum_sql = f"PRAGMA incremental_vacuum({some_pages})"
                    else:
                        vacuum_sql = f"PRAGMA incremental_vacuum({pages})"

                    # We must consume all results for the pragma to run to completion.
                    # fetchone() may cause it to stop after processing a small number
                    # of pages. fetchall() ensures the entire freelist is processed.
                    db.execute(vacuum_sql + ";").fetchall()
                finally:
                    db.isolation_level = original_isolation_level

                after = db.execute("PRAGMA freelist_count;").fetchone()[0]
                pages_recovered = before - after
                if pages_recovered > 0:
                    page_size = db.execute("PRAGMA page_size").fetchone()[0]
                    kb_recovered = (pages_recovered * page_size) / 1024
                    log.info(f"Cleaned {pages_recovered} pages (~{kb_recovered:.0f} KB); Remaining: {after}")

        except Exception as exc:
            log.error("Incremental vacuum error: %s", exc)

    def count(self) -> int:
        try:
            with self._read_conn("status count") as db:
                return db.execute("SELECT COUNT(*) FROM spots").fetchone()[0]
        except Exception:
            return 0

    def oldest_newest(self) -> tuple[int | None, int | None]:
        """Return (oldest_t, newest_t) for status reporting."""
        try:
            with self._read_conn("status min/max") as db:
                row = db.execute("SELECT (SELECT MIN(t) FROM spots), (SELECT MAX(t) FROM spots)").fetchone()
                return (row[0], row[1]) if row else (None, None)
        except Exception:
            return None, None
