#!/usr/bin/env python3
"""4-phase multi-tenant drift workload executor and full-scan reference oracle."""
import csv
import hashlib
import json
import os
import random
import resource
import sqlite3
import time
from typing import Any

from engines import BaseSQLEngine, detect_aura_version
from gen_data import TAGS, build_zipf_cdf, sample_zipf


def load_csv_rows(path: str) -> list[tuple]:
    rows = []
    with open(path, "r", encoding="utf-8") as f:
        r = csv.reader(f)
        next(r)  # header
        for row in r:
            rows.append((int(row[0]), int(row[1]), int(row[2]), int(row[3]), int(row[4]), row[5]))
    return rows


def current_rss_mb() -> float:
    try:
        with open("/proc/self/status", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    kb = int(line.split()[1])
                    return round(kb / 1024.0, 2)
    except Exception:
        pass
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 2)


def peak_rss_mb() -> float:
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 2)


def percentile(vals: list[float], p: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(round((p / 100.0) * (len(s) - 1)))))
    return round(s[idx], 4)


def canonical_checksum(results: list[tuple]) -> str:
    h = hashlib.sha256()
    for row in results:
        h.update(repr(tuple(row)).encode("utf-8"))
        h.update(b"\n")
    return h.hexdigest()[:16]


def ref_query(rows: list[tuple], template: str, params: tuple) -> list[tuple]:
    """Full-scan reference implementation for differential checksum verification."""
    if template == "q1_pk":
        target = params[0]
        return [r for r in rows if r[0] == target]
    if template == "q1_tenant_ts":
        ten, lo, hi = params
        matched = [r for r in rows if r[2] == ten and lo <= r[1] <= hi]
        matched.sort(key=lambda r: r[1], reverse=True)
        return matched[:50]
    if template == "q2_incident":
        ten, st, tag, ts_lo = params
        matched = [(r[0], r[1], r[4]) for r in rows if r[2] == ten and r[3] == st and r[5] == tag and r[1] >= ts_lo]
        matched.sort(key=lambda r: r[1], reverse=True)
        return matched[:100]
    if template == "q3_risk_agg":
        lo, hi, amt_lo, s1, s2 = params
        acc: dict[int, list[int]] = {}
        for r in rows:
            if lo <= r[1] <= hi and r[4] >= amt_lo and (r[3] == s1 or r[3] == s2):
                st = r[3]
                if st not in acc:
                    acc[st] = [0, 0]
                acc[st][0] += 1
                acc[st][1] += r[4]
        return [(st, acc[st][0], acc[st][1]) for st in sorted(acc.keys())]
    if template == "q4_tag_status":
        tag, st = params
        matched = [(r[0],) for r in rows if r[5] == tag and r[3] == st]
        matched.sort(key=lambda r: r[0])
        return matched[:100]
    if template == "q4_status_amt":
        st, lo, hi = params
        cnt = sum(1 for r in rows if r[3] == st and lo <= r[4] <= hi)
        return [(cnt,)]
    raise ValueError(f"Unknown template: {template}")


def build_verification_suite(meta: dict, seed: int) -> dict[str, list[tuple[str, tuple]]]:
    """Deterministic per-phase sample queries run on the initial loaded dataset for exact checksums."""
    rng = random.Random(seed + 99991)
    tenant_cdf = build_zipf_cdf(1000, 1.1)
    tag_cdf = build_zipf_cdf(len(TAGS), 1.1)
    ts_min = meta["ts_min"]
    ts_max = meta["ts_max"]
    span = ts_max - ts_min
    p95_amt = meta["p95_amount"]
    n_rows = meta["rows"]

    p1 = []
    for _ in range(5):
        p1.append(("q1_pk", (rng.randint(1, n_rows),)))
    for _ in range(5):
        ten = sample_zipf(rng, tenant_cdf) + 1
        lo = ts_min + rng.randint(0, max(1, span - 5000))
        p1.append(("q1_tenant_ts", (ten, lo, min(ts_max, lo + 5000))))

    p2 = []
    hot_lo = ts_min + int(span * 0.85)
    for _ in range(8):
        ten = sample_zipf(rng, tenant_cdf) + 1
        tag = TAGS[sample_zipf(rng, tag_cdf)]
        p2.append(("q2_incident", (ten, 2, tag, hot_lo)))

    p3 = []
    for _ in range(6):
        lo = ts_min + int(span * rng.uniform(0.50, 0.85))
        p3.append(("q3_risk_agg", (lo, ts_max, p95_amt, 2, 3)))

    p4 = []
    for _ in range(4):
        tag = TAGS[sample_zipf(rng, tag_cdf)]
        p4.append(("q4_tag_status", (tag, rng.randint(0, 4))))
    for _ in range(4):
        st = rng.randint(0, 4)
        lo = rng.randint(0, 20000)
        p4.append(("q4_status_amt", (st, lo, lo + 10000)))

    return {"phase1": p1, "phase2": p2, "phase3": p3, "phase4": p4}


def verify_checksums(engine: BaseSQLEngine, base_rows: list[tuple], meta: dict, seed: int, check_ref: bool = True) -> dict[str, Any]:
    suite = build_verification_suite(meta, seed)
    out: dict[str, Any] = {}
    all_ok = True
    for phase, queries in suite.items():
        h = hashlib.sha256()
        mismatches = 0
        for tmpl, params in queries:
            got = engine.query(tmpl, params)
            got_norm = [tuple(r) for r in got]
            if check_ref:
                exp = ref_query(base_rows, tmpl, params)
                if got_norm != exp:
                    mismatches += 1
                    all_ok = False
            h.update(f"{tmpl}:{params}:{canonical_checksum(got_norm)}\n".encode("utf-8"))
        out[phase] = {"checksum": h.hexdigest()[:16], "mismatches": mismatches, "queries": len(queries)}
    out["all_ok"] = all_ok
    return out


def run_benchmark(
    engine: BaseSQLEngine,
    data_dir: str,
    scale: str = "smoke",
    seed: int = 1,
    phase_secs: float | None = None,
    batch_size: int = 100,
    verify_ref: bool = True,
) -> dict[str, Any]:
    with open(os.path.join(data_dir, "meta.json"), "r", encoding="utf-8") as f:
        meta = json.load(f)

    if phase_secs is None:
        phase_secs = 15.0 if scale == "smoke" else 60.0

    need_base_rows = verify_ref or (not hasattr(engine, "load_csv"))
    base_rows = load_csv_rows(meta["events_path"]) if need_base_rows else []
    rows_loaded_count = len(base_rows) if need_base_rows else int(meta["rows"])
    extra_rows = load_csv_rows(meta["inserts_path"])
    extra_idx = 0

    def take_extra(count: int) -> list[tuple]:
        nonlocal extra_idx
        if extra_idx + count <= len(extra_rows):
            chunk = extra_rows[extra_idx : extra_idx + count]
            extra_idx += count
            return chunk
        # Synthesize deterministic overflow rows if phase runs long
        out = []
        base_id = meta["rows"] + len(extra_rows) + extra_idx + 1
        for k in range(count):
            rid = base_id + k
            out.append((rid, 1700000000000 + rid, (rid % 1000) + 1, rid % 5, (rid * 13) % 100001, TAGS[rid % len(TAGS)]))
        extra_idx += count
        return out

    t_load0 = time.perf_counter()
    engine.setup()
    if hasattr(engine, "load_csv"):
        engine.load_csv(meta["events_path"])
    else:
        engine.load(base_rows)
    load_sec = round(time.perf_counter() - t_load0, 4)

    explain_plans = engine.explain_plans()
    checksums = verify_checksums(engine, base_rows, meta, seed, check_ref=verify_ref)

    rng = random.Random(seed + 1000)
    tenant_cdf = build_zipf_cdf(1000, 1.1)
    tag_cdf = build_zipf_cdf(len(TAGS), 1.1)
    ts_min = meta["ts_min"]
    ts_max = meta["ts_max"]
    span = max(1, ts_max - ts_min)
    p95_amt = meta["p95_amount"]
    n_rows = meta["rows"]

    def run_phase(phase_name: str, weights: list[tuple[str, float]], concurrent_writers: int = 0) -> dict[str, Any]:
        t0 = time.perf_counter()
        lat_by_tmpl: dict[str, list[float]] = {}
        buckets: dict[int, list[float]] = {}
        writes_rows = 0
        write_retries = 0
        queries_total = 0

        # Concurrent write sub-scenario if requested
        concurrent_res = None
        if concurrent_writers > 0:
            batches_per_writer = 10 if scale == "smoke" else 30
            w_batches = []
            for _ in range(concurrent_writers):
                wb = [take_extra(batch_size) for _ in range(batches_per_writer)]
                w_batches.append(wb)
            concurrent_res = engine.concurrent_insert_workers(w_batches)
            writes_rows += concurrent_res["rows_inserted"]
            write_retries += concurrent_res["conflict_retries"]

        # Timed mixed read/write loop
        loop_t0 = time.perf_counter()
        while True:
            elapsed = time.perf_counter() - loop_t0
            if elapsed >= phase_secs:
                break
            u = rng.random()
            acc = 0.0
            chosen = weights[-1][0]
            for name, w in weights:
                acc += w
                if u <= acc:
                    chosen = name
                    break

            if chosen == "write":
                chunk = take_extra(batch_size)
                r = engine.insert_batch(chunk)
                writes_rows += len(chunk)
                write_retries += r
                continue

            if chosen == "q1_pk":
                params = (rng.randint(1, n_rows),)
            elif chosen == "q1_tenant_ts":
                ten = sample_zipf(rng, tenant_cdf) + 1
                lo = ts_min + rng.randint(0, max(1, span - 5000))
                params = (ten, lo, min(ts_max, lo + 5000))
            elif chosen == "q2_incident":
                ten = sample_zipf(rng, tenant_cdf) + 1
                tag = TAGS[sample_zipf(rng, tag_cdf)]
                if rng.random() < 0.80:
                    lo = ts_min + int(span * 0.85)
                else:
                    lo = ts_min + int(span * rng.uniform(0.0, 0.85))
                params = (ten, 2, tag, lo)
            elif chosen == "q3_risk_agg":
                lo = ts_min + int(span * rng.uniform(0.50, 0.85))
                params = (lo, ts_max, p95_amt, 2, 3)
            elif chosen == "q4_tag_status":
                tag = TAGS[sample_zipf(rng, tag_cdf)]
                params = (tag, rng.randint(0, 4))
            elif chosen == "q4_status_amt":
                st = rng.randint(0, 4)
                lo = rng.randint(0, 20000)
                params = (st, lo, lo + 10000)
            else:
                raise ValueError(chosen)

            qt0 = time.perf_counter()
            engine.query(chosen, params)
            qms = (time.perf_counter() - qt0) * 1000.0
            lat_by_tmpl.setdefault(chosen, []).append(qms)
            sec_bucket = int(time.perf_counter() - loop_t0)
            buckets.setdefault(sec_bucket, []).append(qms)
            queries_total += 1

        total_elapsed = max(1e-6, time.perf_counter() - t0)
        tmpl_stats = {}
        all_lats = []
        for k, vals in lat_by_tmpl.items():
            all_lats.extend(vals)
            tmpl_stats[k] = {
                "count": len(vals),
                "p50_ms": percentile(vals, 50),
                "p95_ms": percentile(vals, 95),
                "p99_ms": percentile(vals, 99),
            }
        bucket_p99 = [
            {"sec": sec, "count": len(buckets[sec]), "p99_ms": percentile(buckets[sec], 99)}
            for sec in sorted(buckets.keys())
        ]
        res = {
            "phase": phase_name,
            "elapsed_sec": round(total_elapsed, 4),
            "writes_rows": writes_rows,
            "write_ops_per_sec": round(writes_rows / total_elapsed, 2),
            "conflict_retries": write_retries,
            "queries_total": queries_total,
            "overall_p50_ms": percentile(all_lats, 50),
            "overall_p95_ms": percentile(all_lats, 95),
            "overall_p99_ms": percentile(all_lats, 99),
            "templates": tmpl_stats,
            "buckets_p99_ms": bucket_p99,
            "rss_mb": round(current_rss_mb() + (engine.extra_rss_mb() if hasattr(engine, "extra_rss_mb") else 0.0), 2),
            "disk_bytes": engine.disk_bytes(),
        }
        if hasattr(engine, "phase_telemetry"):
            res["adaptive_telemetry"] = engine.phase_telemetry()
        if concurrent_res is not None:
            res["concurrent_write_subscenario"] = concurrent_res
        return res

    phases = {}
    phases["phase1"] = run_phase(
        "phase1_day1_normal",
        [("write", 0.30), ("q1_pk", 0.35), ("q1_tenant_ts", 0.35)],
        concurrent_writers=4,
    )
    phases["phase2"] = run_phase(
        "phase2_incident_ops",
        [("write", 0.20), ("q2_incident", 0.80)],
        concurrent_writers=0,
    )
    phases["phase3"] = run_phase(
        "phase3_risk_adhoc",
        [("write", 0.25), ("q3_risk_agg", 0.70), ("q2_incident", 0.05)],
        concurrent_writers=0,
    )
    phases["phase4"] = run_phase(
        "phase4_drift_concurrent",
        [("write", 0.50), ("q1_pk", 0.15), ("q1_tenant_ts", 0.15), ("q4_tag_status", 0.10), ("q4_status_amt", 0.10)],
        concurrent_writers=4,
    )

    result = {
        "env": {
            "aura_version": detect_aura_version(),
            "sqlite_version": sqlite3.sqlite_version,
            "engine_info": engine.version_info(),
            "pragmas": engine.pragmas,
        },
        "config": {
            "scale": scale,
            "seed": seed,
            "rows_loaded": rows_loaded_count,
            "phase_secs": phase_secs,
            "batch_size": batch_size,
            "events_sha256": meta["events_sha256"],
        },
        "load_sec": load_sec,
        "load_ops_per_sec": round(rows_loaded_count / max(1e-6, load_sec), 2),
        "explain_plans": explain_plans,
        "checksums": checksums,
        "phases": phases,
        "peak_rss_mb": round(peak_rss_mb() + (engine.extra_peak_rss_mb() if hasattr(engine, "extra_peak_rss_mb") else 0.0), 2),
        "runner_peak_rss_mb": peak_rss_mb(),
        "engine_peak_rss_mb": round(engine.extra_peak_rss_mb(), 2) if hasattr(engine, "extra_peak_rss_mb") else peak_rss_mb(),
        "final_disk_bytes": engine.disk_bytes(),
        "total_conflict_retries": engine.conflict_retries,
    }
    if hasattr(engine, "final_adaptive_report"):
        result["adaptive_report"] = engine.final_adaptive_report()
    engine.close()
    return result
