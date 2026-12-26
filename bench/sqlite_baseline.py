#!/usr/bin/env python3
"""SQLite 3-profile baseline runner (default-dba | full-index | pk-only)."""
import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from engines import SQLiteEngine
from gen_data import generate_dataset
from workload import run_benchmark


def main():
    ap = argparse.ArgumentParser(description="Run SQLite 4-phase drift benchmark baseline")
    ap.add_argument("--profile", choices=["default-dba", "full-index", "pk-only"], default="default-dba")
    ap.add_argument("--scale", choices=["smoke", "full"], default="smoke")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument("--phase-secs", type=float, default=None)
    ap.add_argument("--data", default=None, help="Existing data directory (default: <out>/data)")
    ap.add_argument("--out", required=True)
    ap.add_argument("--no-ref-verify", action="store_true")
    ap.add_argument("--cache-mb", type=int, default=0)
    ap.add_argument("--sync", choices=["normal", "full"], default="normal")
    args = ap.parse_args()

    os.makedirs(args.out, exist_ok=True)
    data_dir = args.data or os.path.join(args.out, "data")
    if not os.path.exists(os.path.join(data_dir, "meta.json")):
        generate_dataset(args.scale, args.seed, data_dir)

    for run_idx in range(1, args.repeat + 1):
        db_path = os.path.join(args.out, f"sqlite_{args.profile}_r{run_idx}.db")
        engine = SQLiteEngine(db_path=db_path, profile=args.profile, journal_mode="wal", cache_mb=args.cache_mb, sync_mode=args.sync)
        res = run_benchmark(
            engine=engine,
            data_dir=data_dir,
            scale=args.scale,
            seed=args.seed,
            phase_secs=args.phase_secs,
            verify_ref=not args.no_ref_verify,
        )
        res["run_index"] = run_idx
        res["config_id"] = f"sqlite-{args.profile}"
        out_file = os.path.join(args.out, f"sqlite_{args.profile}_wal_r{run_idx}.json")
        with open(out_file, "w", encoding="utf-8") as f:
            json.dump(res, f, indent=2)
        if not res["checksums"]["all_ok"]:
            print(f"ERROR: checksum mismatch in {out_file}", file=sys.stderr)
            sys.exit(2)
        print(f"OK {out_file} load={res['load_sec']}s p2_p99={res['phases']['phase2']['overall_p99_ms']}ms disk={res['final_disk_bytes']}")


if __name__ == "__main__":
    main()
