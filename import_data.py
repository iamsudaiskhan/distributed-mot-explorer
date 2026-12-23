"""Load the MOT CSV files in parallel. Each MPI process loads its own files into its own shard.

    mpiexec -n 2 python import_data.py --data data
"""
import argparse
import csv
import sqlite3
import time
from itertools import islice
from pathlib import Path

from mpi4py import MPI

import shard


def share_out(sizes, workers):
    """Split files between workers: biggest first, each to whoever has the least so far.

    `sizes` maps file -> bytes. Returns one list of files per worker.
    """
    load, share = [0] * workers, [[] for _ in range(workers)]
    for file in sorted(sizes, key=lambda f: (-sizes[f], str(f))):
        worker = load.index(min(load))
        share[worker].append(file)
        load[worker] += sizes[file]
    return share


def load(db, path, limit=None):
    """Load one CSV file. Returns (rows loaded, rows rejected)."""
    good = bad = 0
    with open(path, encoding="utf-8", errors="replace", newline="") as file:
        header = file.readline()
        delimiter = "|" if header.count("|") > header.count(",") else ","
        rows = islice(csv.reader(file, delimiter=delimiter, quotechar='"', escapechar="\\"), limit)
        while batch := list(islice(rows, 5000)):
            cleaned = [pair for pair in map(shard.clean, batch) if pair]
            db.executemany("INSERT OR IGNORE INTO vehicle VALUES (?, ?, ?, ?, ?, ?, ?, ?)", (v for v, _ in cleaned))
            db.executemany("INSERT OR IGNORE INTO test VALUES (?, ?, ?, ?, ?, ?, ?)", (t for _, t in cleaned))
            good += len(cleaned)
            bad += len(batch) - len(cleaned)
    db.commit()
    return good, bad


def main():
    parser = argparse.ArgumentParser(description="Load MOT test results in parallel.")
    parser.add_argument("--data", default="data", help="folder with the CSV files")
    parser.add_argument("--db", default="db", help="folder for the shards")
    parser.add_argument("--limit", type=int, help="only read this many rows of each file")
    args = parser.parse_args()
    comm = MPI.COMM_WORLD
    rank, size = comm.Get_rank(), comm.Get_size()

    # One process lists the files, so that all of them agree on the split.
    share = None
    if rank == 0:
        files = {p: p.stat().st_size for p in Path(args.data).rglob("*.csv")
                 if not any(word in p.name.lower() for word in ("item", "fail"))}
        share = share_out(files, size)
    share = comm.bcast(share, root=0)
    if not any(share):
        if rank == 0:
            print(f"No CSV files found in {args.data}")
        return

    path = shard.shard_path(args.db, rank, size)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.unlink(missing_ok=True)
    db = sqlite3.connect(path)
    db.executescript("PRAGMA journal_mode = OFF; PRAGMA synchronous = OFF;" + shard.SCHEMA)

    comm.Barrier()
    start = time.perf_counter()
    good = bad = 0
    for file in share[rank]:
        loaded, rejected = load(db, file, args.limit)
        good, bad = good + loaded, bad + rejected
        print(f"[process {rank}] {file.name}: {loaded:,} rows, {rejected:,} rejected", flush=True)
    db.executescript(shard.INDEXES)
    db.close()
    seconds = time.perf_counter() - start

    totals = comm.reduce((good, bad), op=lambda x, y: (x[0] + y[0], x[1] + y[1]), root=0)
    times = comm.gather(seconds, root=0)
    if rank == 0:
        print(f"Loaded {totals[0]:,} tests ({totals[1]:,} rejected). "
              f"Seconds per process: {', '.join(f'{t:.1f}' for t in times)}")


if __name__ == "__main__":
    main()
