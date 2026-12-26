#!/usr/bin/env python3
"""Unified benchmark engine drivers for SQLite, Turso (WAL & MVCC), and adaptive-db."""
import csv
import importlib.metadata
import os
import sqlite3
import subprocess
import threading
import time
from typing import Any

CREATE_TABLE_SQL = """
CREATE TABLE events (
  id        INTEGER PRIMARY KEY,
  ts        INTEGER NOT NULL,
  tenant_id INTEGER NOT NULL,
  status    INTEGER NOT NULL,
  amount    INTEGER NOT NULL,
  tag       TEXT    NOT NULL
)
"""

PROFILE_INDEXES = {
    "pk-only": [],
    "default-dba": [
        "CREATE INDEX idx_ts ON events(ts)",
        "CREATE INDEX idx_tenant_ts ON events(tenant_id, ts)",
    ],
    "full-index": [
        "CREATE INDEX idx_ts ON events(ts)",
        "CREATE INDEX idx_tenant_ts ON events(tenant_id, ts)",
        "CREATE INDEX idx_tenant_status_tag ON events(tenant_id, status, tag)",
        "CREATE INDEX idx_ts_amount ON events(ts, amount)",
        "CREATE INDEX idx_tag_status ON events(tag, status)",
        "CREATE INDEX idx_status_amount ON events(status, amount)",
    ],
}

QUERY_TEMPLATES = {
    "q1_pk": "SELECT id, ts, tenant_id, status, amount, tag FROM events WHERE id = ?",
    "q1_tenant_ts": (
        "SELECT id, ts, tenant_id, status, amount, tag FROM events "
        "WHERE tenant_id = ? AND ts BETWEEN ? AND ? ORDER BY ts DESC LIMIT 50"
    ),
    "q2_incident": (
        "SELECT id, ts, amount FROM events "
        "WHERE tenant_id = ? AND status = ? AND tag = ? AND ts >= ? ORDER BY ts DESC LIMIT 100"
    ),
    "q3_risk_agg": (
        "SELECT status, COUNT(*), SUM(amount) FROM events "
        "WHERE ts BETWEEN ? AND ? AND amount >= ? AND status IN (?, ?) "
        "GROUP BY status ORDER BY status"
    ),
    "q4_tag_status": (
        "SELECT id FROM events WHERE tag = ? AND status = ? ORDER BY id LIMIT 100"
    ),
    "q4_status_amt": (
        "SELECT COUNT(*) FROM events WHERE status = ? AND amount BETWEEN ? AND ?"
    ),
}

SAMPLE_PARAMS = {
    "q1_pk": (42,),
    "q1_tenant_ts": (1, 1700000000001, 1700000050000),
    "q2_incident": (1, 2, "web", 1700000085000),
    "q3_risk_agg": (1700000050000, 1700000100000, 5000, 2, 3),
    "q4_tag_status": ("web", 2),
    "q4_status_amt": (1, 1000, 10000),
}


def detect_turso() -> dict[str, Any]:
    try:
        import turso  # type: ignore
        conn = turso.connect(":memory:")
        ver = conn.execute("SELECT turso_version()").fetchone()[0]
        conn.close()
        try:
            pkg_ver = importlib.metadata.version("pyturso")
        except Exception:
            pkg_ver = str(ver)
        return {"available": True, "turso_version": str(ver), "pyturso_version": pkg_ver}
    except Exception as e:
        return {
            "available": False,
            "error": str(e),
            "install_hint": "pip install pyturso  # or: uv pip install pyturso",
        }


def detect_aura_version() -> str:
    try:
        out = subprocess.check_output(["aura", "--version"], stderr=subprocess.STDOUT, text=True, timeout=5)
        return out.strip()
    except Exception:
        return "unavailable"


def db_disk_bytes(db_path: str) -> int:
    total = 0
    for suffix in ["", "-wal", "-shm", "-journal", "-log", ".log"]:
        p = db_path + suffix
        if os.path.exists(p):
            total += os.path.getsize(p)
    return total


class BaseSQLEngine:
    engine_name = "base"

    def __init__(self, db_path: str, profile: str, journal_mode: str = "wal", cache_mb: int = 0, sync_mode: str = "normal"):
        if profile not in PROFILE_INDEXES:
            raise ValueError(f"Unknown profile: {profile}")
        self.db_path = db_path
        self.profile = profile
        self.journal_mode = journal_mode.lower()
        self.cache_mb = cache_mb
        self.sync_mode = sync_mode.upper()
        self.conn = None
        self.pragmas: dict[str, Any] = {}
        self.conflict_retries = 0
        self._clean_files()

    def _clean_files(self):
        for suffix in ["", "-wal", "-shm", "-journal", "-log", ".log"]:
            p = self.db_path + suffix
            if os.path.exists(p):
                os.remove(p)

    def _connect(self, path: str):
        raise NotImplementedError

    def _configure_conn(self, conn):
        jm = "mvcc" if self.journal_mode == "mvcc" else "WAL"
        conn.execute(f"PRAGMA journal_mode='{jm}'" if jm == "mvcc" else f"PRAGMA journal_mode={jm}").fetchall()
        conn.execute(f"PRAGMA synchronous={self.sync_mode}")
        if self.cache_mb > 0:
            try:
                conn.execute(f"PRAGMA cache_size=-{self.cache_mb * 1024}")
            except Exception:
                pass
        try:
            conn.execute("PRAGMA temp_store=MEMORY")
        except Exception:
            pass
        try:
            conn.execute("PRAGMA busy_timeout=5000")
        except Exception:
            pass

    def _read_pragmas(self, conn) -> dict[str, Any]:
        out = {}
        for p in ["journal_mode", "synchronous", "page_size", "cache_size", "temp_store", "mmap_size"]:
            try:
                r = conn.execute(f"PRAGMA {p}").fetchone()
                out[p] = r[0] if r else None
            except Exception as e:
                out[p] = f"unsupported ({e})"
        return out

    def setup(self):
        self.conn = self._connect(self.db_path)
        self._configure_conn(self.conn)
        self.pragmas = self._read_pragmas(self.conn)
        self.conn.execute(CREATE_TABLE_SQL)
        for sql in PROFILE_INDEXES[self.profile]:
            self.conn.execute(sql)
        self.conn.commit()

    def load(self, rows: list[tuple], batch_size: int = 5000):
        sql = "INSERT INTO events (id, ts, tenant_id, status, amount, tag) VALUES (?, ?, ?, ?, ?, ?)"
        for i in range(0, len(rows), batch_size):
            chunk = rows[i : i + batch_size]
            self.conn.execute("BEGIN CONCURRENT" if self.journal_mode == "mvcc" else "BEGIN")
            self.conn.executemany(sql, chunk)
            self.conn.execute("COMMIT")
        self.conn.execute("ANALYZE")

    def insert_batch(self, rows: list[tuple]) -> int:
        sql = "INSERT INTO events (id, ts, tenant_id, status, amount, tag) VALUES (?, ?, ?, ?, ?, ?)"
        retries = 0
        for attempt in range(20):
            try:
                if self.journal_mode == "mvcc":
                    self.conn.execute("BEGIN CONCURRENT")
                    for r in rows:
                        self.conn.execute(sql, r)
                    self.conn.execute("COMMIT")
                else:
                    self.conn.execute("BEGIN IMMEDIATE")
                    self.conn.executemany(sql, rows)
                    self.conn.execute("COMMIT")
                return retries
            except Exception as e:
                msg = str(e).lower()
                if any(k in msg for k in ("busy", "locked", "conflict", "write", "mvcc")):
                    retries += 1
                    self.conflict_retries += 1
                    try:
                        self.conn.execute("ROLLBACK")
                    except Exception:
                        pass
                    time.sleep(0.001 * (attempt + 1))
                    continue
                raise
        raise RuntimeError("insert_batch exceeded max retries")

    def query(self, template: str, params: tuple) -> list[tuple]:
        sql = QUERY_TEMPLATES[template]
        cur = self.conn.execute(sql, params)
        return cur.fetchall()

    def explain_plans(self) -> dict[str, list[str]]:
        plans = {}
        for name, sql in QUERY_TEMPLATES.items():
            try:
                rows = self.conn.execute("EXPLAIN QUERY PLAN " + sql, SAMPLE_PARAMS[name]).fetchall()
                plans[name] = [" | ".join(str(x) for x in r) for r in rows]
            except Exception as e:
                plans[name] = [f"error: {e}"]
        return plans

    def concurrent_insert_workers(self, worker_batches: list[list[list[tuple]]]) -> dict[str, Any]:
        """Run N concurrent writer connections, each committing its own list of row batches."""
        sql = "INSERT INTO events (id, ts, tenant_id, status, amount, tag) VALUES (?, ?, ?, ?, ?, ?)"
        retries_list = [0] * len(worker_batches)
        inserted_list = [0] * len(worker_batches)
        errors: list[str] = []

        def worker(idx: int, batches: list[list[tuple]]):
            c = self._connect(self.db_path)
            try:
                self._configure_conn(c)
                for batch in batches:
                    for attempt in range(50):
                        try:
                            if self.journal_mode == "mvcc":
                                c.execute("BEGIN CONCURRENT")
                                for r in batch:
                                    c.execute(sql, r)
                                c.execute("COMMIT")
                            else:
                                c.execute("BEGIN IMMEDIATE")
                                for r in batch:
                                    c.execute(sql, r)
                                c.execute("COMMIT")
                            inserted_list[idx] += len(batch)
                            break
                        except Exception as e:
                            msg = str(e).lower()
                            if any(k in msg for k in ("busy", "locked", "conflict", "mvcc", "database is locked")):
                                retries_list[idx] += 1
                                try:
                                    c.execute("ROLLBACK")
                                except Exception:
                                    pass
                                time.sleep(0.001 * min(attempt + 1, 10))
                                continue
                            errors.append(f"worker {idx}: {e}")
                            return
            finally:
                c.close()

        t0 = time.perf_counter()
        threads = [threading.Thread(target=worker, args=(i, b)) for i, b in enumerate(worker_batches)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        elapsed = max(1e-6, time.perf_counter() - t0)
        total_retries = sum(retries_list)
        total_rows = sum(inserted_list)
        self.conflict_retries += total_retries
        return {
            "writers": len(worker_batches),
            "rows_inserted": total_rows,
            "elapsed_sec": round(elapsed, 4),
            "write_ops_per_sec": round(total_rows / elapsed, 2),
            "conflict_retries": total_retries,
            "errors": errors,
        }

    def disk_bytes(self) -> int:
        return db_disk_bytes(self.db_path)

    def version_info(self) -> dict[str, Any]:
        return {"engine": self.engine_name, "profile": self.profile, "journal_mode": self.journal_mode}

    def close(self):
        if self.conn is not None:
            self.conn.close()
            self.conn = None


class SQLiteEngine(BaseSQLEngine):
    engine_name = "sqlite"

    def _connect(self, path: str):
        return sqlite3.connect(path, isolation_level=None, timeout=30.0)

    def load_csv(self, csv_path: str, batch_size: int = 5000):
        sql = "INSERT INTO events (id, ts, tenant_id, status, amount, tag) VALUES (?, ?, ?, ?, ?, ?)"
        batch = []
        with open(csv_path, "r", encoding="utf-8") as f:
            r = csv.reader(f)
            next(r)
            for row in r:
                batch.append((int(row[0]), int(row[1]), int(row[2]), int(row[3]), int(row[4]), row[5]))
                if len(batch) >= batch_size:
                    self.conn.execute("BEGIN")
                    self.conn.executemany(sql, batch)
                    self.conn.execute("COMMIT")
                    batch.clear()
        if batch:
            self.conn.execute("BEGIN")
            self.conn.executemany(sql, batch)
            self.conn.execute("COMMIT")
        self.conn.execute("ANALYZE")

    def load(self, rows: list[tuple], batch_size: int = 5000):
        sql = "INSERT INTO events (id, ts, tenant_id, status, amount, tag) VALUES (?, ?, ?, ?, ?, ?)"
        for i in range(0, len(rows), batch_size):
            chunk = rows[i : i + batch_size]
            self.conn.execute("BEGIN")
            self.conn.executemany(sql, chunk)
            self.conn.execute("COMMIT")
        self.conn.execute("ANALYZE")

    def insert_batch(self, rows: list[tuple]) -> int:
        sql = "INSERT INTO events (id, ts, tenant_id, status, amount, tag) VALUES (?, ?, ?, ?, ?, ?)"
        retries = 0
        for attempt in range(20):
            try:
                self.conn.execute("BEGIN IMMEDIATE")
                self.conn.executemany(sql, rows)
                self.conn.execute("COMMIT")
                return retries
            except Exception as e:
                if "locked" in str(e).lower() or "busy" in str(e).lower():
                    retries += 1
                    self.conflict_retries += 1
                    try:
                        self.conn.execute("ROLLBACK")
                    except Exception:
                        pass
                    time.sleep(0.001 * (attempt + 1))
                    continue
                raise
        raise RuntimeError("sqlite insert_batch exceeded max retries")

    def version_info(self) -> dict[str, Any]:
        return {
            "engine": "sqlite",
            "sqlite_version": sqlite3.sqlite_version,
            "profile": self.profile,
            "journal_mode": self.journal_mode,
        }


class TursoEngine(BaseSQLEngine):
    engine_name = "turso"

    def load_csv(self, csv_path: str, batch_size: int = 5000):
        sql = "INSERT INTO events (id, ts, tenant_id, status, amount, tag) VALUES (?, ?, ?, ?, ?, ?)"
        batch = []
        with open(csv_path, "r", encoding="utf-8") as f:
            r = csv.reader(f)
            next(r)
            for row in r:
                batch.append((int(row[0]), int(row[1]), int(row[2]), int(row[3]), int(row[4]), row[5]))
                if len(batch) >= batch_size:
                    self.conn.execute("BEGIN")
                    self.conn.executemany(sql, batch)
                    self.conn.execute("COMMIT")
                    batch.clear()
        if batch:
            self.conn.execute("BEGIN")
            self.conn.executemany(sql, batch)
            self.conn.execute("COMMIT")

    def __init__(self, db_path: str, profile: str, journal_mode: str = "wal", cache_mb: int = 0, sync_mode: str = "normal"):
        info = detect_turso()
        if not info["available"]:
            raise RuntimeError(f"Turso unavailable: {info['error']}. Install with: {info['install_hint']}")
        self._turso_info = info
        super().__init__(db_path, profile, journal_mode, cache_mb=cache_mb, sync_mode=sync_mode)

    def _connect(self, path: str):
        import turso  # type: ignore
        return turso.connect(path, isolation_level=None)

    def version_info(self) -> dict[str, Any]:
        return {
            "engine": "turso",
            "turso_version": self._turso_info["turso_version"],
            "pyturso_version": self._turso_info["pyturso_version"],
            "profile": self.profile,
            "journal_mode": self.journal_mode,
        }
