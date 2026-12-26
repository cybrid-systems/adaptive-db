#!/usr/bin/env python3
"""adaptive-db benchmark driver for the shared 4-phase multi-tenant drift framework."""
import argparse
import json
import os
import subprocess
import sys
import threading
import time
from typing import Any

from engines import BaseSQLEngine, detect_aura_version
from gen_data import generate_dataset
from workload import run_benchmark


def _proc_rss_mb(pid: int) -> tuple[float, float]:
    """Return (VmRSS_MB, VmHWM_MB) for a given PID."""
    cur_mb = 0.0
    hwm_mb = 0.0
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    cur_mb = int(line.split()[1]) / 1024.0
                elif line.startswith("VmHWM:"):
                    hwm_mb = int(line.split()[1]) / 1024.0
    except Exception:
        pass
    return round(cur_mb, 2), round(hwm_mb, 2)


class AdaptiveDBEngine(BaseSQLEngine):
    engine_name = "adaptive-db"

    def __init__(
        self,
        db_path: str,
        adaptive: bool = True,
        budget_ratio: float = 0.20,
        window_size: int = 100,
        wal_sync: str = "none",
        disk_store: bool = False,
        cache_budget_mb: int = 0,
    ):
        self.db_path = db_path
        self.wal_sync = wal_sync
        self.disk_store = disk_store
        self.cache_budget_mb = cache_budget_mb
        self.profile = "adaptive" if adaptive else "no-adaptive"
        if disk_store:
            sm = wal_sync if wal_sync != "none" else "normal"
            self.journal_mode = f"disk-seg+wal-{sm}"
        else:
            self.journal_mode = "in-memory+snapshot" if wal_sync == "none" else f"wal-{wal_sync}"
        self.conflict_retries = 0
        self.adaptive = adaptive
        self.budget_ratio = budget_ratio
        self.window_size = window_size
        self.proc: subprocess.Popen | None = None
        self._lock = threading.Lock()
        self._peak_child_rss = 0.0
        self._peak_index_ratio = 0.0
        self._phase_ratios: list[dict[str, Any]] = []
        self._repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        self.pragmas = {
            "adaptive": adaptive,
            "index_budget_ratio": budget_ratio,
            "observer_window_size": window_size,
            "segment_rows": 65536,
            "storage_mode": "disk-immutable-seg+lru-cache+wal" if disk_store else "immutable-segment+delta+zonemap",
            "wal_sync": wal_sync,
            "disk_store": disk_store,
            "cache_budget_mb": cache_budget_mb,
        }

    def _send(self, line: str) -> None:
        assert self.proc is not None and self.proc.stdin is not None
        self.proc.stdin.write(line.encode("ascii") + b"\n")
        self.proc.stdin.flush()

    def _readline_bytes(self) -> bytes:
        assert self.proc is not None and self.proc.stdout is not None
        ln = self.proc.stdout.readline()
        if not ln:
            err = self.proc.stderr.read() if self.proc.stderr else b""
            if isinstance(err, bytes):
                err = err.decode("utf-8", "replace")
            raise RuntimeError(f"adaptive_server exited unexpectedly: {err}")
        return ln.rstrip(b"\r\n")

    def _readline(self) -> str:
        return self._readline_bytes().decode("utf-8")

    def setup(self) -> None:
        env = os.environ.copy()
        aura_bin = os.environ.get("ADB_AURA_BIN", "/home/box/.aura/current/bin/aura")
        if not os.path.exists(aura_bin):
            aura_bin = "aura"
        server_path = os.path.join(self._repo_root, "bench", "adaptive_server.aura")
        self.proc = subprocess.Popen(
            [aura_bin, "--quiet", "--preset", "dev", "--grant", "ffi", server_path],
            cwd=self._repo_root,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            bufsize=-1,
            env=env,
        )
        if self.disk_store:
            seg_dir = f"{self.db_path}.segs"
            if os.path.isdir(seg_dir):
                for fn in os.listdir(seg_dir):
                    try:
                        os.remove(os.path.join(seg_dir, fn))
                    except OSError:
                        pass
        elif self.wal_sync != "none":
            wal_file = f"{self.db_path}.wal"
            if os.path.exists(wal_file):
                os.remove(wal_file)
        self._send(f"OPEN\t{1 if self.adaptive else 0}\t{self.budget_ratio}\t{self.window_size}\t{self.db_path}\t{self.wal_sync}\t{1 if self.disk_store else 0}\t{self.cache_budget_mb}")
        resp = self._readline()
        if not resp.startswith("OK"):
            raise RuntimeError(f"OPEN failed: {resp}")

    def _format_batch_sexp(self, rows: list[tuple]) -> str:
        ids = " ".join(str(r[0]) for r in rows)
        tss = " ".join(str(r[1]) for r in rows)
        tens = " ".join(str(r[2]) for r in rows)
        stats = " ".join(str(r[3]) for r in rows)
        amts = " ".join(str(r[4]) for r in rows)
        tags = " ".join(f'"{r[5]}"' for r in rows)
        return f"(#({ids}) #({tss}) #({tens}) #({stats}) #({amts}) #({tags}))"

    def load_csv(self, csv_path: str) -> None:
        with self._lock:
            self._send(f"LOAD\t{csv_path}")
            resp = self._readline()
            if not resp.startswith("OK"):
                raise RuntimeError(f"LOAD failed: {resp}")
        self._sample_rss()

    def load(self, rows: list[tuple]) -> None:
        chunk_size = 65536
        for i in range(0, len(rows), chunk_size):
            self.insert_batch(rows[i : i + chunk_size])
        with self._lock:
            self._send("FREEZE")
            resp = self._readline()
            if not resp.startswith("OK"):
                raise RuntimeError(f"FREEZE failed: {resp}")
        self._sample_rss()



    def _sample_rss(self) -> float:
        if self.proc is None:
            return 0.0
        cur, hwm = _proc_rss_mb(self.proc.pid)
        if hwm > self._peak_child_rss:
            self._peak_child_rss = hwm
        if cur > self._peak_child_rss:
            self._peak_child_rss = cur
        return cur

    def extra_rss_mb(self) -> float:
        return self._sample_rss()

    def extra_peak_rss_mb(self) -> float:
        self._sample_rss()
        return round(self._peak_child_rss, 2)

    def query(self, template: str, params: tuple) -> list[tuple]:
        with self._lock:
            if template == "q1_pk":
                self._send(f"Q1_PK\t{params[0]}")
                hdr = self._readline_bytes().split(b"\t")
                n = int(hdr[1])
                out = []
                for _ in range(n):
                    p = self._readline_bytes().split(b"\t")
                    out.append((int(p[0]), int(p[1]), int(p[2]), int(p[3]), int(p[4]), p[5].decode("ascii")))
                return out
            if template == "q1_tenant_ts":
                self._send(f"Q1_TENANT_TS\t{params[0]}\t{params[1]}\t{params[2]}")
                hdr = self._readline_bytes().split(b"\t")
                n = int(hdr[1])
                out = []
                for _ in range(n):
                    p = self._readline_bytes().split(b"\t")
                    out.append((int(p[0]), int(p[1]), int(p[2]), int(p[3]), int(p[4]), p[5].decode("ascii")))
                return out
            if template == "q2_incident":
                self._send(f"Q2_INCIDENT\t{params[0]}\t{params[1]}\t{params[2]}\t{params[3]}")
                hdr = self._readline().split("\t")
                n = int(hdr[1])
                out = []
                for _ in range(n):
                    p = self._readline().split("\t")
                    out.append((int(p[0]), int(p[1]), int(p[2])))
                return out
            if template == "q3_risk_agg":
                self._send(f"Q3_RISK_AGG\t{params[0]}\t{params[1]}\t{params[2]}\t{params[3]}\t{params[4]}")
                hdr = self._readline().split("\t")
                n = int(hdr[1])
                out = []
                for _ in range(n):
                    p = self._readline().split("\t")
                    out.append((int(p[0]), int(p[1]), int(p[2])))
                return out
            if template == "q4_tag_status":
                self._send(f"Q4_TAG_STATUS\t{params[0]}\t{params[1]}")
                hdr = self._readline().split("\t")
                n = int(hdr[1])
                out = []
                for _ in range(n):
                    out.append((int(self._readline()),))
                return out
            if template == "q4_status_amt":
                self._send(f"Q4_STATUS_AMT\t{params[0]}\t{params[1]}\t{params[2]}")
                hdr = self._readline().split("\t")
                n = int(hdr[1])
                out = []
                for _ in range(n):
                    out.append((int(self._readline()),))
                return out
            raise ValueError(f"Unknown template: {template}")

    def insert_batch(self, rows: list[tuple]) -> int:
        """Append a batch. Returns conflict retries (always 0: single delta writer path), not row count."""
        if not rows:
            return 0
        payload = ";".join(f"{r[0]},{r[1]},{r[2]},{r[3]},{r[4]},{r[5]}" for r in rows)
        with self._lock:
            assert self.proc is not None and self.proc.stdin is not None
            self.proc.stdin.write(f"INS\t0\t{payload}\n".encode("ascii"))
            self.proc.stdin.flush()
            resp = self._readline()
            if not resp.startswith("OK"):
                raise RuntimeError(f"INS failed: {resp}")
        return 0

    def insert_shard(self, shard: int, rows: list[tuple]) -> int:
        if not rows:
            return 0
        payload = ";".join(f"{r[0]},{r[1]},{r[2]},{r[3]},{r[4]},{r[5]}" for r in rows)
        with self._lock:
            assert self.proc is not None and self.proc.stdin is not None
            self.proc.stdin.write(f"INS\t{shard}\t{payload}\n".encode("ascii"))
            self.proc.stdin.flush()
            resp = self._readline()
            if not resp.startswith("OK"):
                raise RuntimeError(f"INS failed: {resp}")
        return 0

    def concurrent_insert_workers(self, writer_batches: list[list[list[tuple]]]) -> dict[str, Any]:
        """Run concurrent Python writer threads against adaptive-db's delta append path."""
        t0 = time.perf_counter()
        total_rows = 0
        errors = []

        def worker(shard: int, batches: list[list[tuple]]):
            nonlocal total_rows
            try:
                for b in batches:
                    # Format the CSV payload outside the transport lock so writers
                    # only serialize on the short stdin/stdout exchange.
                    self.insert_shard(shard, b)
                    total_rows += len(b)
            except Exception as e:
                errors.append(str(e))

        threads = [threading.Thread(target=worker, args=(i, wb)) for i, wb in enumerate(writer_batches)]
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        elapsed = max(1e-6, time.perf_counter() - t0)
        return {
            "writers": len(writer_batches),
            "rows_inserted": total_rows,
            "elapsed_sec": round(elapsed, 4),
            "write_ops_per_sec": round(total_rows / elapsed, 2),
            "conflict_retries": 0,
            "errors": errors,
        }

    def phase_telemetry(self) -> dict[str, Any]:
        with self._lock:
            self._send("STATS")
            parts = self._readline().split("\t")
        idx_b = int(parts[1])
        data_b = max(1, int(parts[2]))
        ratio = round(idx_b / data_b, 4)
        if ratio > self._peak_index_ratio:
            self._peak_index_ratio = ratio
        t = {
            "index_memory_bytes": idx_b,
            "data_memory_bytes": data_b,
            "index_mem_ratio": ratio,
            "rebind_count": int(parts[3]),
            "active_sig": parts[4],
            "rows_scanned": int(parts[5]),
            "index_hits": int(parts[6]),
            "zonemap_excludes": int(parts[7]),
            "decision_log_len": int(parts[8]),
            "segments": int(parts[9]),
            "delta_rows": int(parts[10]),
        }
        self._phase_ratios.append(t)
        self._sample_rss()
        return t

    def final_adaptive_report(self) -> dict[str, Any]:
        with self._lock:
            self._send("LOGS")
            dhdr = self._readline().split("\t")
            dlen = int(dhdr[1])
            dlog = []
            for _ in range(dlen):
                p = self._readline().split("\t")
                dlog.append({
                    "win": int(p[0]),
                    "action": p[1],
                    "detail": p[2],
                    "index_bytes": int(p[3]),
                    "budget_bytes": int(p[4]),
                })
            rhdr = self._readline().split("\t")
            rlen = int(rhdr[1])
            rlog = []
            for _ in range(rlen):
                p = self._readline().split("\t")
                rlog.append({"sig": p[0], "status": p[1], "reason": p[2] if len(p) > 2 else ""})
            chdr = self._readline().split("\t")
            clen = int(chdr[1])
            churn = {}
            for _ in range(clen):
                p = self._readline().split("\t")
                churn[p[0]] = int(p[1])
            clog = []
            chdr2 = self._readline().split("\t")
            if chdr2 and chdr2[0] == "CLOG":
                for _ in range(int(chdr2[1])):
                    p = self._readline().split("\t")
                    clog.append({
                        "win": int(p[0]),
                        "from": p[1],
                        "to": p[2],
                        "trigger": p[3],
                        "convergence_ms": int(float(p[4])),
                        "window_queries": int(float(p[5])),
                        "cold_scan_ms": float(p[6]),
                        "cold_max_ms": float(p[7]),
                    })
        return {
            "convergence_log": clog,
            "peak_index_mem_ratio": self._peak_index_ratio,
            "budget_ratio_cap": self.budget_ratio,
            "budget_ok": self._peak_index_ratio <= self.budget_ratio + 1e-6,
            "decision_log": dlog,
            "rebind_log": rlog,
            "churn_counts": churn,
            "cache_stats": self.cache_stats() if self.disk_store else {},
        }

    def explain_plans(self) -> dict[str, list[str]]:
        return {
            "q1_pk": ["ZoneMap(id) + O(log N) binary search on id-ordered Segment/Delta"],
            "q1_tenant_ts": ["ZoneMap(ts) + adaptive local hash index on tenant_id (when hot)"],
            "q2_incident": ["ZoneMap(ts) + adaptive local hash(tenant_id)/inverted(status,tag) + mutate:rebind"],
            "q3_risk_agg": ["ZoneMap(ts) + Database Cracking on amount + mutate:rebind"],
            "q4_tag_status": ["Adaptive local inverted(tag,status) + mutate:rebind"],
            "q4_status_amt": ["Adaptive local inverted(status) + Database Cracking on amount + mutate:rebind"],
        }

    def cache_stats(self) -> dict[str, int]:
        with self._lock:
            self._send("CACHE_STATS")
            p = self._readline().split("\t")
        if len(p) >= 13 and p[0] == "CACHE_STATS":
            return {
                "budget_bytes": int(p[1]),
                "used_bytes": int(p[2]),
                "peak_used_bytes": int(p[3]),
                "hits": int(p[4]),
                "misses": int(p[5]),
                "evictions": int(p[6]),
                "evicted_bytes": int(p[7]),
                "pread_ops": int(p[8]),
                "pread_bytes": int(p[9]),
                "flush_segs": int(p[10]),
                "flush_bytes": int(p[11]),
                "resident_cols": int(p[12]),
            }
        return {}

    def disk_bytes(self) -> int:
        total = 0
        if self.disk_store:
            seg_dir = f"{self.db_path}.segs"
            if os.path.isdir(seg_dir):
                for fn in os.listdir(seg_dir):
                    fp = os.path.join(seg_dir, fn)
                    if os.path.isfile(fp):
                        total += os.path.getsize(fp)
            return total
        if self.wal_sync != "none":
            wal_file = f"{self.db_path}.wal"
            if os.path.exists(wal_file):
                total += os.path.getsize(wal_file)
        return total

    def version_info(self) -> dict[str, Any]:
        return {
            "engine": "adaptive-db",
            "aura_version": detect_aura_version(),
            "adaptive": self.adaptive,
            "budget_ratio": self.budget_ratio,
        }

    def close(self) -> None:
        if self.proc is not None:
            try:
                self._send("QUIT")
                self.proc.wait(timeout=5)
            except Exception:
                self.proc.kill()
            self.proc = None


def main():
    ap = argparse.ArgumentParser(description="Run adaptive-db 4-phase drift benchmark")
    ap.add_argument("--scale", choices=["smoke", "full"], default="smoke")
    ap.add_argument("--adaptive", choices=["on", "off"], default="on")
    ap.add_argument("--budget-ratio", type=float, default=0.20)
    ap.add_argument("--window-size", type=int, default=100)
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--phase-secs", type=float, default=None)
    ap.add_argument("--data", default=None)
    ap.add_argument("--out", required=True)
    ap.add_argument("--no-ref-verify", action="store_true")
    ap.add_argument("--wal-sync", choices=["none", "off", "normal", "full"], default="none")
    ap.add_argument("--disk-store", action="store_true")
    ap.add_argument("--cache-budget-mb", type=int, default=0)
    args = ap.parse_args()

    os.makedirs(args.out, exist_ok=True)
    data_dir = args.data or os.path.join(args.out, "data")
    if not os.path.exists(os.path.join(data_dir, "meta.json")):
        generate_dataset(args.scale, args.seed, data_dir)

    adaptive_on = args.adaptive == "on"
    disk_sfx = f"-disk-c{args.cache_budget_mb}m" if args.disk_store else ""
    wal_sfx = "" if args.wal_sync == "none" else f"-wal-{args.wal_sync}"
    cfg_id = ("adaptive-db" if adaptive_on else "adaptive-db-off") + disk_sfx + wal_sfx

    for run_idx in range(1, args.repeat + 1):
        file_sfx = (f"_disk_c{args.cache_budget_mb}m" if args.disk_store else "") + ("" if args.wal_sync == "none" else f"_wal_{args.wal_sync}")
        snap_path = os.path.join(args.out, f"adaptive_{args.adaptive}{file_sfx}_r{run_idx}.snap")
        engine = AdaptiveDBEngine(
            db_path=snap_path,
            adaptive=adaptive_on,
            budget_ratio=args.budget_ratio,
            window_size=args.window_size,
            wal_sync=args.wal_sync,
            disk_store=args.disk_store,
            cache_budget_mb=args.cache_budget_mb,
        )
        res = run_benchmark(
            engine=engine,
            data_dir=data_dir,
            scale=args.scale,
            seed=args.seed,
            phase_secs=args.phase_secs,
            verify_ref=not args.no_ref_verify,
        )
        res["run_index"] = run_idx
        res["config_id"] = cfg_id
        out_file = os.path.join(args.out, f"adaptive_{args.adaptive}{file_sfx}_r{run_idx}.json")
        with open(out_file, "w", encoding="utf-8") as f:
            json.dump(res, f, indent=2)
        if not res["checksums"]["all_ok"]:
            print(f"ERROR: checksum mismatch in {out_file}", file=sys.stderr)
            sys.exit(2)
        ar = res.get("adaptive_report", {})
        print(
            f"OK {out_file} load={res['load_sec']}s "
            f"p1_p99={res['phases']['phase1']['overall_p99_ms']}ms "
            f"p2_p99={res['phases']['phase2']['overall_p99_ms']}ms "
            f"p3_p99={res['phases']['phase3']['overall_p99_ms']}ms "
            f"p4_p99={res['phases']['phase4']['overall_p99_ms']}ms "
            f"peak_idx_ratio={ar.get('peak_index_mem_ratio', 0)*100:.2f}% "
            f"rss={res['peak_rss_mb']}MB"
        )


if __name__ == "__main__":
    main()
