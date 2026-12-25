#!/usr/bin/env python3
"""Aggregate benchmark JSON runs into median / min / max CSV and Markdown reports."""
import argparse
import csv
import glob
import json
import os
import statistics
import sys


def agg_stats(vals: list[float]) -> dict:
    if not vals:
        return {"median": 0.0, "min": 0.0, "max": 0.0}
    return {
        "median": round(statistics.median(vals), 4),
        "min": round(min(vals), 4),
        "max": round(max(vals), 4),
    }


def main():
    ap = argparse.ArgumentParser(description="Aggregate benchmark JSON results")
    ap.add_argument("--in", dest="in_dir", required=True)
    ap.add_argument("--out-csv", default=None)
    ap.add_argument("--out-md", default=None)
    args = ap.parse_args()

    files = sorted(glob.glob(os.path.join(args.in_dir, "*.json")))
    by_cfg: dict[str, list[dict]] = {}
    not_run: list[dict] = []
    for p in files:
        base = os.path.basename(p)
        if base in ("meta.json", "adaptive_db_status.json"):
            continue
        with open(p, "r", encoding="utf-8") as f:
            d = json.load(f)
        if d.get("status") == "not run":
            not_run.append(d)
            continue
        if "phases" not in d or "config_id" not in d:
            continue
        by_cfg.setdefault(d["config_id"], []).append(d)

    # Cross-engine checksum agreement check
    phase_checksums: dict[str, set[str]] = {}
    for cfg, runs in by_cfg.items():
        for r in runs:
            cs = r.get("checksums", {})
            for ph in ("phase1", "phase2", "phase3", "phase4"):
                if ph in cs:
                    phase_checksums.setdefault(ph, set()).add(cs[ph]["checksum"])

    checksum_consistent = all(len(v) <= 1 for v in phase_checksums.values())

    csv_rows = []
    md_lines = [
        "# Benchmark Summary",
        "",
        f"- Cross-engine sample checksums consistent: **{checksum_consistent}**",
        "",
        "| Config | Runs | Load (s) | P1 Write ops/s | P1 P99 (ms) | P2 P99 (ms) | P3 P99 (ms) | P4 Write ops/s | P4 P99 (ms) | Retries | Peak RSS (MB) | Disk (MB) |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]

    for cfg in sorted(by_cfg.keys()):
        runs = by_cfg[cfg]
        load_s = agg_stats([r["load_sec"] for r in runs])
        p1_w = agg_stats([r["phases"]["phase1"]["write_ops_per_sec"] for r in runs])
        p1_p99 = agg_stats([r["phases"]["phase1"]["overall_p99_ms"] for r in runs])
        p2_p99 = agg_stats([r["phases"]["phase2"]["overall_p99_ms"] for r in runs])
        p3_p99 = agg_stats([r["phases"]["phase3"]["overall_p99_ms"] for r in runs])
        p4_w = agg_stats([r["phases"]["phase4"]["write_ops_per_sec"] for r in runs])
        p4_p99 = agg_stats([r["phases"]["phase4"]["overall_p99_ms"] for r in runs])
        retries = agg_stats([r.get("total_conflict_retries", 0) for r in runs])
        rss = agg_stats([r["peak_rss_mb"] for r in runs])
        disk = agg_stats([r["final_disk_bytes"] / (1024 * 1024) for r in runs])

        md_lines.append(
            f"| {cfg} | {len(runs)} | {load_s['median']:.2f} ({load_s['min']:.2f}-{load_s['max']:.2f}) "
            f"| {p1_w['median']:.0f} | {p1_p99['median']:.3f} | {p2_p99['median']:.3f} "
            f"| {p3_p99['median']:.3f} | {p4_w['median']:.0f} | {p4_p99['median']:.3f} "
            f"| {retries['median']:.0f} | {rss['median']:.1f} | {disk['median']:.2f} |"
        )
        for ph in ("phase1", "phase2", "phase3", "phase4"):
            p50 = agg_stats([r["phases"][ph]["overall_p50_ms"] for r in runs])
            p95 = agg_stats([r["phases"][ph]["overall_p95_ms"] for r in runs])
            p99 = agg_stats([r["phases"][ph]["overall_p99_ms"] for r in runs])
            wops = agg_stats([r["phases"][ph]["write_ops_per_sec"] for r in runs])
            csv_rows.append({
                "config_id": cfg,
                "runs": len(runs),
                "phase": ph,
                "write_ops_median": wops["median"],
                "write_ops_min": wops["min"],
                "write_ops_max": wops["max"],
                "p50_median_ms": p50["median"],
                "p95_median_ms": p95["median"],
                "p99_median_ms": p99["median"],
                "p99_min_ms": p99["min"],
                "p99_max_ms": p99["max"],
                "retries_median": retries["median"],
                "peak_rss_mb_median": rss["median"],
                "disk_mb_median": round(disk["median"], 3),
                "checksum_consistent": checksum_consistent,
            })

    if not_run:
        md_lines.append("")
        md_lines.append("## Skipped / Not Run")
        for nr in not_run:
            md_lines.append(f"- {nr['config_id']}: {nr['reason']}")

    out_csv = args.out_csv or os.path.join(args.in_dir, "summary.csv")
    out_md = args.out_md or os.path.join(args.in_dir, "summary.md")
    if csv_rows:
        with open(out_csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(csv_rows[0].keys()))
            w.writeheader()
            w.writerows(csv_rows)
    with open(out_md, "w", encoding="utf-8") as f:
        f.write("\n".join(md_lines) + "\n")

    print("\n".join(md_lines))
    if not checksum_consistent:
        print("ERROR: Cross-engine checksum mismatch detected!", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    main()
