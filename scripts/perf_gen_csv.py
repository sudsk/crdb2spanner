#!/usr/bin/env python3
"""Generate perf.items rows as CSV files for CockroachDB's IMPORT INTO (much faster than INSERTs).

    python3 perf_gen_csv.py --rows 10000000 --files 8 --out /mnt/crdb/data/extern/perf

Same values as scripts/perf_seed.sh. Columns, in order:
id, seq, customer, status, amount, created_at, updated_at, attrs, note
"""
import argparse
import csv
import hashlib
import json
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from multiprocessing import Pool

STATUSES = ["new", "paid", "shipped", "delivered", "returned"]


def write_file(args):
    path, first, last = args
    now = datetime.now(timezone.utc)
    now_s = now.isoformat()
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        for g in range(first, last + 1):
            w.writerow([
                uuid.uuid4(), g, f"cust-{g % 100000}", STATUSES[g % 5],
                f"{(g % 100000) / 100 + 0.99:.2f}",
                (now - timedelta(seconds=g % 86400)).isoformat(), now_s,
                json.dumps({"region": f"r{g % 20}", "score": (g % 1000) / 10, "tags": ["a", "b"]}),
                hashlib.md5(str(g).encode()).hexdigest() * 4,
            ])
    return path, last - first + 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, required=True)
    ap.add_argument("--files", type=int, default=8)
    ap.add_argument("--start", type=int, default=0, help="rows get seq start+1 .. start+rows")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    per = -(-a.rows // a.files)
    jobs = []
    for i in range(a.files):
        first = a.start + i * per + 1
        last = min(a.start + (i + 1) * per, a.start + a.rows)
        if first <= last:
            jobs.append((os.path.join(a.out, f"items-{a.start + i * per:011d}.csv"), first, last))
    t0 = time.time()
    with Pool(min(len(jobs), os.cpu_count() or 1)) as pool:
        for path, n in pool.imap_unordered(write_file, jobs):
            print(f"  {os.path.basename(path)}: {n:,} rows ({time.time() - t0:.0f}s)", flush=True)
    names = ", ".join(f"'nodelocal://1/{os.path.basename(a.out.rstrip('/'))}/{os.path.basename(p)}'" for p, _, _ in jobs)
    print(f"\ndone in {time.time() - t0:.0f}s. Import (as root):\n"
          f"IMPORT INTO perf.items (id, seq, customer, status, amount, created_at, updated_at, attrs, note)\n"
          f"  CSV DATA ({names});")


if __name__ == "__main__":
    main()
