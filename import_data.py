"""Load the MOT CSV files in parallel. Each MPI process loads its own pieces into its own shard.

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

PIECE = 100_000_000  # bytes

# Rows are first added to plain tables in the order they are read, then sorted once into the real ones.
# Inserting straight into the real tables means writing in random places, which gets slow after millions of rows.
WAITING = """
CREATE TABLE new_vehicle AS SELECT * FROM vehicle WHERE 0;
CREATE TABLE new_test AS SELECT * FROM test WHERE 0;
"""
SORT = """
INSERT OR IGNORE INTO vehicle SELECT * FROM new_vehicle ORDER BY vehicle_id, rowid;
DROP TABLE new_vehicle;
INSERT OR IGNORE INTO test SELECT * FROM new_test ORDER BY test_id, rowid;
DROP TABLE new_test;
"""


def share_out(sizes, workers):
    """Split pieces between workers: biggest first, each to whoever has the least so far.

    `sizes` maps piece -> bytes. Returns one list of pieces per worker.
    """
    load, share = [0] * workers, [[] for _ in range(workers)]
    for piece in sorted(sizes, key=lambda p: (-sizes[p], p)):
        worker = load.index(min(load))
        share[worker].append(piece)
        load[worker] += sizes[piece]
    return share


def cut(sizes, piece=PIECE):
    """Cut big files into pieces, so that one huge file can still be shared. Returns {(file, start, end): bytes}."""
    return {(file, start, min(start + piece, size)): min(piece, size - start)
            for file, size in sizes.items() for start in range(0, size, piece)}


def lines(file, start, end):
    """Yield the lines that begin between two positions, so no line is lost or read twice."""
    if start:
        # Step back one byte: this skips a line cut in half, but keeps one that begins exactly here.
        file.seek(start - 1)
        file.readline()
    while file.tell() < end and (line := file.readline()):
        yield line.decode("utf-8", "replace")


def load(db, path, start=0, end=None, limit=None):
    """Load one CSV file, or the piece between two byte positions. Returns (rows loaded, rows rejected)."""
    good = bad = 0
    with open(path, "rb") as file:
        header = file.readline()
        delimiter = "|" if header.count(b"|") > header.count(b",") else ","
        piece = lines(file, start, path.stat().st_size if end is None else end)
        rows = islice(csv.reader(piece, delimiter=delimiter, quotechar='"', escapechar="\\"), limit)
        while batch := list(islice(rows, 5000)):
            cleaned = [pair for pair in map(shard.clean, batch) if pair]
            db.executemany("INSERT INTO new_vehicle VALUES (?, ?, ?, ?, ?, ?, ?, ?)", (v for v, _ in cleaned))
            db.executemany("INSERT INTO new_test VALUES (?, ?, ?, ?, ?, ?, ?)", (t for _, t in cleaned))
            good += len(cleaned)
            bad += len(batch) - len(cleaned)
    db.commit()
    return good, bad


def main():
    parser = argparse.ArgumentParser(description="Load MOT test results in parallel.")
    parser.add_argument("--data", default="data", help="folder with the CSV files")
    parser.add_argument("--db", default="db", help="folder for the shards")
    parser.add_argument("--limit", type=int, help="only read this many rows of each piece")
    args = parser.parse_args()
    comm = MPI.COMM_WORLD
    rank, size = comm.Get_rank(), comm.Get_size()

    # One process lists the files, so that all of them agree on the split.
    share = None
    if rank == 0:
        files = {p: p.stat().st_size for p in Path(args.data).rglob("*.csv")
                 if not any(word in p.name.lower() for word in ("item", "fail"))}
        share = share_out(cut(files), size)
    share = comm.bcast(share, root=0)
    if not any(share):
        if rank == 0:
            print(f"No CSV files found in {args.data}")
        return

    path = shard.shard_path(args.db, rank, size)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.unlink(missing_ok=True)
    db = sqlite3.connect(path)
    db.executescript("PRAGMA journal_mode = OFF; PRAGMA synchronous = OFF; PRAGMA cache_size = -400000;"
                     + shard.SCHEMA + WAITING)

    comm.Barrier()
    start = time.perf_counter()
    good = bad = 0
    for done, (file, first, last) in enumerate(share[rank], 1):
        loaded, rejected = load(db, file, first, last, args.limit)
        good, bad = good + loaded, bad + rejected
        print(f"[process {rank}] piece {done} of {len(share[rank])}: {good:,} rows so far", flush=True)
    db.executescript(SORT + shard.INDEXES)
    db.close()
    seconds = time.perf_counter() - start

    totals = comm.reduce((good, bad), op=lambda x, y: (x[0] + y[0], x[1] + y[1]), root=0)
    times = comm.gather(seconds, root=0)
    if rank == 0:
        print(f"Loaded {totals[0]:,} tests ({totals[1]:,} rejected). "
              f"Seconds per process: {', '.join(f'{t:.1f}' for t in times)}")


if __name__ == "__main__":
    main()
