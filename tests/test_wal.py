"""Run from the repo root: python3 -m unittest tests/test_wal.py"""

import importlib.util, os, pathlib, sys, tempfile, time, unittest
from dataclasses import replace
from unittest import mock

# The package dir has a hyphen, so load it under the name the image uses.
_pkg = pathlib.Path(__file__).resolve().parents[1] / "app" / "pskr-mqtt-cache"
_spec = importlib.util.spec_from_file_location("pskr_mqtt_cache", _pkg / "__init__.py",
                                               submodule_search_locations=[str(_pkg)])
sys.modules["pskr_mqtt_cache"] = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(sys.modules["pskr_mqtt_cache"])

from fastapi import HTTPException
from pskr_mqtt_cache import api, database
from pskr_mqtt_cache.config import DatabaseConfig


class WalTest(unittest.TestCase):
    def test_truncate_wait_is_capped_then_cools_down(self):
        path = os.path.join(tempfile.mkdtemp(), "spots.db")
        db = database.SpotDatabase(replace(DatabaseConfig(), path=path, read_pool_size=2))
        spot = {"t": int(time.time()), "sl": "EL97", "rl": "FN42", "sc": "K1", "rc": "W1AW", "f": 1}
        db.insert_batch([spot, dict(spot, sc="K2")])
        with mock.patch.object(database, "_WAL_ESCALATE_PAGES", 0), \
             mock.patch.object(database, "_TRUNCATE_TIMEOUT_MS", 200):
            with db._read_conn("pinned") as r:
                cur = r.execute("SELECT * FROM spots")
                cur.fetchone()   # an unfinished cursor (2 rows, 1 read) pins a snapshot
                db.insert_batch([dict(spot, sc="K3")])
                t0 = time.monotonic()
                db.checkpoint()
                self.assertLess(time.monotonic() - t0, 2)
                self.assertGreater(db._escalate_blocked_until, time.monotonic())
                self.assertEqual(db._write_db.execute("PRAGMA busy_timeout").fetchone()[0], 30000)
                with self.assertNoLogs(database.log, "WARNING"):   # cooling down: no second TRUNCATE
                    db.checkpoint()
                cur.close()   # rollback() alone does not release it
            db._escalate_blocked_until = 0
            db.checkpoint()
        self.assertEqual(os.path.getsize(path + "-wal"), 0)

    def test_grid_queries_match_prefix_and_use_4char_index(self):
        with tempfile.TemporaryDirectory() as d:
            db = database.SpotDatabase(replace(DatabaseConfig(), path=os.path.join(d, "s.db"),
                                               read_pool_size=1))
            db.insert_batch([{"t": int(time.time()), "sl": "EM10", "rl": g, "sc": f"K{i}", "rc": "W1AW", "f": 1}
                             for i, g in enumerate(("FN20ab", "FN20cd", "FN21ab"))])
            self.assertEqual(db.query_spots(bygrid="FN20").count("\n"), 2)
            self.assertEqual(db.query_spots(bygrid="fn20ab").count("\n"), 1)
            self.assertEqual(db.query_spots(ofgrid="EM10").count("\n"), 3)
            self.assertEqual(db.query_spots(ofgrid="AA00"), "")
            plan = " ".join(r[3] for r in db._write_db.execute(
                "EXPLAIN QUERY PLAN SELECT t FROM spots WHERE t >= 0 AND substr(r_grid,1,4) = 'FN20' ORDER BY t DESC"))
            self.assertIn("idx_r_grid4_t", plan)
            self.assertNotIn("TEMP B-TREE", plan)   # index order serves ORDER BY t DESC

    def test_spots_csv_format_and_newest_first(self):
        with tempfile.TemporaryDirectory() as d:
            db = database.SpotDatabase(replace(DatabaseConfig(), path=os.path.join(d, "s.db"),
                                               read_pool_size=1))
            now = int(time.time())
            db.insert_batch([
                {"t": now - 60, "sl": "EM10", "rl": "FN20", "sc": "K1ABC", "rc": "W1AW", "md": "FT8", "f": 14074000, "rp": -12},
                {"t": now, "sl": "EM10", "rl": "FN20", "sc": "VERYLONGCALL1", "rc": "W1AW/QRP/MM", "md": "FT4", "f": 7047500, "rp": 3},
            ])
            self.assertEqual(db.query_spots(ofgrid="EM10"),
                             f"{now},EM10,VERYLONGCA,FN20,W1AW/QRP/M,FT4,7047500,3\n"
                             f"{now - 60},EM10,K1ABC,FN20,W1AW,FT8,14074000,-12\n")

    def test_legacy_db_without_grid4_index_is_recreated(self):
        import sqlite3
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "s.db")
            legacy = sqlite3.connect(path)
            legacy.execute("CREATE TABLE spots (t INTEGER, s_grid TEXT, s_call TEXT, r_grid TEXT, r_call TEXT, mode TEXT, freq INTEGER, snr INTEGER)")
            legacy.execute("CREATE INDEX idx_r_grid_t ON spots(r_grid, t)")
            legacy.execute("INSERT INTO spots VALUES (1, 'EM10', 'K1', 'FN20', 'W1AW', 'FT8', 1, 0)")
            legacy.commit()
            legacy.close()

            db = database.SpotDatabase(replace(DatabaseConfig(), path=path, read_pool_size=1))
            self.assertEqual(db.count(), 0)
            idxs = {r[0] for r in db._write_db.execute("SELECT name FROM sqlite_master WHERE type='index'")}
            self.assertIn("idx_r_grid4_t", idxs)
            self.assertNotIn("idx_r_grid_t", idxs)

            # Reopening a DB that already has idx_r_grid4_t preserves its data.
            db.insert_batch([{"t": int(time.time()), "sl": "EM10", "rl": "FN20", "sc": "K1", "rc": "W1AW", "f": 1}])
            db._write_db.close()
            db2 = database.SpotDatabase(replace(DatabaseConfig(), path=path, read_pool_size=1))
            self.assertEqual(db2.count(), 1)

    def test_failed_query_serves_last_good_answer_then_503(self):
        class Down:
            def query_spots(self, **kw):
                return None
        key = ("", "EL97", "", "", 900)

        def get():
            return api.get_spots(request=None, bygrid=None, ofgrid="EL97", bycall=None, ofcall=None,
                                 maxage=900, db=Down(), _auth=None)

        api._spots_cache[key] = (time.time() - 60, "cached\n")     # past the TTL, inside the stale window
        self.assertEqual(get().body, b"cached\n")
        api._spots_cache[key] = (time.time() - 1000, "cached\n")   # too old to serve
        with self.assertRaises(HTTPException) as e:
            get()
        self.assertEqual(e.exception.status_code, 503)


if __name__ == "__main__":
    unittest.main()
