"""SQLite persistence for run history. Standard library only.

Every run is written to disk as it happens and reloaded when the server starts,
so history survives restarts. Pass ":memory:" for a throwaway database (used by the tests).
"""
import datetime
import json
import os
import sqlite3
import threading

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    id          INTEGER PRIMARY KEY,
    created_at  TEXT NOT NULL,
    time        TEXT NOT NULL,
    source      TEXT,
    handler     TEXT,
    delivery    TEXT,
    final       TEXT,
    summary     TEXT NOT NULL,
    result      TEXT NOT NULL,
    event       TEXT
);
CREATE INDEX IF NOT EXISTS runs_final ON runs(final);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""


class Store:
    def __init__(self, path):
        self.path = path
        if path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._lock = threading.Lock()
        self._db = sqlite3.connect(path, check_same_thread=False)
        if path != ":memory:":
            self._db.execute("PRAGMA journal_mode=WAL")
        self._db.executescript(SCHEMA)
        self._db.commit()

    def load_runs(self):
        with self._lock:
            rows = self._db.execute("SELECT id, time, summary, result, event FROM runs ORDER BY id").fetchall()
        return [{"id": i, "time": t, "summary": json.loads(s), "result": json.loads(r),
                 "event": json.loads(e) if e else None} for i, t, s, r, e in rows]

    def add_run(self, run):
        s = run["summary"]
        with self._lock:
            self._db.execute(
                "INSERT OR REPLACE INTO runs (id, created_at, time, source, handler, delivery, final, summary, result, event)"
                " VALUES (?,?,?,?,?,?,?,?,?,?)",
                (run["id"], datetime.datetime.now().isoformat(timespec="seconds"), run["time"], s.get("source"),
                 s.get("handler"), s.get("delivery"), s.get("final"), json.dumps(s), json.dumps(run["result"]),
                 json.dumps(run["event"]) if run.get("event") is not None else None))
            self._db.commit()

    def clear_runs(self):
        with self._lock:
            self._db.execute("DELETE FROM runs")
            self._db.commit()

    def get_meta(self, key):
        with self._lock:
            row = self._db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else None

    def set_meta(self, key, value):
        with self._lock:
            self._db.execute("INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)", (key, json.dumps(value)))
            self._db.commit()

    def info(self):
        with self._lock:
            n = self._db.execute("SELECT COUNT(*) FROM runs").fetchone()[0]
        size = sum(os.path.getsize(f) for f in (self.path, self.path + "-wal") if self.path != ":memory:" and os.path.exists(f))
        return {"engine": "SQLite", "path": self.path if self.path == ":memory:" else os.path.basename(os.path.dirname(os.path.abspath(self.path))) + "/" + os.path.basename(self.path),
                "persistent": self.path != ":memory:", "runs": n, "size_bytes": size}
