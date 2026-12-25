#!/usr/bin/env python3
"""Deterministic multi-tenant events data generator for adaptive-db benchmarks."""
import argparse
import bisect
import csv
import hashlib
import json
import math
import os
import random

TAGS = [
    "web", "ios", "android", "api", "batch",
    "email", "sms", "push", "webhook", "cron",
    "partner-a", "partner-b", "partner-c", "ads", "organic",
    "referral", "support", "billing", "risk", "other",
]

SCALE_CONFIG = {
    "smoke": {"rows": 100_000, "extra_inserts": 20_000},
    "full": {"rows": 2_000_000, "extra_inserts": 200_000},
}

BASE_TS = 1700000000000


def build_zipf_cdf(n: int, s: float = 1.1) -> list[float]:
    weights = [1.0 / ((k + 1) ** s) for k in range(n)]
    total = sum(weights)
    cdf = []
    acc = 0.0
    for w in weights:
        acc += w / total
        cdf.append(acc)
    cdf[-1] = 1.0
    return cdf


def sample_zipf(rng: random.Random, cdf: list[float]) -> int:
    return bisect.bisect_left(cdf, rng.random())


def sample_status(rng: random.Random) -> int:
    u = rng.random()
    if u < 0.55:
        return 0
    if u < 0.85:
        return 1
    if u < 0.93:
        return 2
    if u < 0.97:
        return 3
    return 4


def sample_amount(rng: random.Random) -> int:
    val = int(math.exp(rng.gauss(6.5, 1.5)))
    if val < 0:
        return 0
    if val > 100_000:
        return 100_000
    return val


def generate_dataset(scale: str, seed: int, out_dir: str, rows_override: int | None = None) -> dict:
    cfg = SCALE_CONFIG[scale]
    n_rows = rows_override if rows_override is not None else cfg["rows"]
    n_extra = cfg["extra_inserts"] if rows_override is None else max(2000, n_rows // 5)

    os.makedirs(out_dir, exist_ok=True)
    rng = random.Random(seed)
    tenant_cdf = build_zipf_cdf(1000, 1.1)
    tag_cdf = build_zipf_cdf(len(TAGS), 1.1)

    events_path = os.path.join(out_dir, "events.csv")
    inserts_path = os.path.join(out_dir, "inserts.csv")

    hasher = hashlib.sha256()
    amount_samples = []
    sample_stride = max(1, n_rows // 10_000)

    with open(events_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["id", "ts", "tenant_id", "status", "amount", "tag"])
        for i in range(1, n_rows + 1):
            ts = BASE_TS + i
            tenant_id = sample_zipf(rng, tenant_cdf) + 1
            status = sample_status(rng)
            amount = sample_amount(rng)
            tag = TAGS[sample_zipf(rng, tag_cdf)]
            row = [i, ts, tenant_id, status, amount, tag]
            w.writerow(row)
            if i % sample_stride == 0:
                amount_samples.append(amount)

    with open(events_path, "rb") as f:
        while True:
            chunk = f.read(1 << 20)
            if not chunk:
                break
            hasher.update(chunk)

    with open(inserts_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["id", "ts", "tenant_id", "status", "amount", "tag"])
        for j in range(1, n_extra + 1):
            i = n_rows + j
            ts = BASE_TS + i
            tenant_id = sample_zipf(rng, tenant_cdf) + 1
            status = sample_status(rng)
            amount = sample_amount(rng)
            tag = TAGS[sample_zipf(rng, tag_cdf)]
            w.writerow([i, ts, tenant_id, status, amount, tag])

    amount_samples.sort()
    p95_idx = min(len(amount_samples) - 1, int(0.95 * len(amount_samples)))
    p95_amount = amount_samples[p95_idx] if amount_samples else 10000

    meta = {
        "scale": scale,
        "seed": seed,
        "rows": n_rows,
        "extra_inserts": n_extra,
        "ts_min": BASE_TS + 1,
        "ts_max": BASE_TS + n_rows,
        "p95_amount": p95_amount,
        "events_sha256": hasher.hexdigest(),
        "events_path": os.path.abspath(events_path),
        "inserts_path": os.path.abspath(inserts_path),
    }
    meta_path = os.path.join(out_dir, "meta.json")
    with open(meta_path, "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2)
    return meta


def main():
    ap = argparse.ArgumentParser(description="Generate deterministic multi-tenant events dataset")
    ap.add_argument("--scale", choices=["smoke", "full"], default="smoke")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--out", required=True)
    ap.add_argument("--rows", type=int, default=None, help="Optional row count override")
    args = ap.parse_args()
    meta = generate_dataset(args.scale, args.seed, args.out, args.rows)
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
