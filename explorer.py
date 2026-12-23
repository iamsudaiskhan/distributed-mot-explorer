"""Search the shards and compare pass rates. Every process answers from its own shard.

    mpiexec -n 2 python explorer.py                                        (window)
    mpiexec -n 2 python explorer.py search --make FORD --model FOCUS --year 2014
    mpiexec -n 2 python explorer.py passrate --make KIA --model RIO --by age
"""
import argparse
import heapq
import sys
import time

from mpi4py import MPI

import shard

QUERIES = {"search": shard.search, "pass_counts": shard.pass_counts}


class Cluster:
    """Process 0 sends each question to every process, itself included, and merges the answers."""

    def __init__(self, comm, db):
        self.comm, self.db = comm, db
        self.rank, self.timing = comm.Get_rank(), ""

    def answer(self, question):
        start = time.perf_counter()
        try:
            name, options = question
            result, error = QUERIES[name](self.db, **options), None
        except Exception as problem:  # an error must travel back, or the other processes wait for ever
            result, error = None, f"process {self.rank}: {problem}"
        return result, error, time.perf_counter() - start

    def ask(self, name, **options):
        start = time.perf_counter()
        question = (name, options)
        self.comm.bcast(question, root=0)
        answers = self.comm.gather(self.answer(question), root=0)
        self.timing = (", ".join(f"process {i} {seconds:.2f}s" for i, (_, _, seconds) in enumerate(answers))
                       + f", total {time.perf_counter() - start:.2f}s")
        errors = [error for _, error, _ in answers if error]
        if errors:
            raise RuntimeError("; ".join(errors))
        return [result for result, _, _ in answers]

    def work(self):
        while (question := self.comm.bcast(None, root=0)) is not None:
            self.comm.gather(self.answer(question), root=0)

    def stop(self):
        self.comm.bcast(None, root=0)

    def search(self, limit, **filters):
        # Each shard sends only its first `limit` rows, which is enough to know the first `limit` overall.
        parts = self.ask("search", limit=limit, **filters)
        rows = heapq.merge(*(rows for _, rows in parts), key=lambda row: row[0])
        return sum(count for count, _ in parts), [row for _, row in zip(range(limit), rows)]

    def pass_rates(self, by, **filters):
        """Return [(bucket, percent passed, tests)]. Counts are added first: averaging the rates would be wrong."""
        passed, tested = {}, {}
        for part in self.ask("pass_counts", by=by, **filters):
            for bucket, (p, n) in part.items():
                passed[bucket] = passed.get(bucket, 0) + p
                tested[bucket] = tested.get(bucket, 0) + n
        return [(b, 100 * passed[b] / tested[b], tested[b]) for b in sorted(tested)]


def bucket_name(bucket, by):
    return f"age {bucket}" if by == "age" else f"{bucket * 10}-{bucket * 10 + 10}k miles"


def print_search(cluster, limit, filters):
    count, rows = cluster.search(limit, **filters)
    print(f"{count:,} matching tests, first {len(rows)} shown ({cluster.timing})")
    table = [shard.COLUMNS] + [["" if v is None else str(v) for v in row] for row in rows]
    widths = [max(map(len, column)) for column in zip(*table)]
    for row in table:
        print("  ".join(cell.ljust(width) for cell, width in zip(row, widths)).rstrip())


def print_pass_rates(cluster, by, filters):
    rates = cluster.pass_rates(by, **filters)
    print(f"{sum(n for _, _, n in rates):,} tests ({cluster.timing})")
    for bucket, rate, tests in rates:
        print(f"{bucket_name(bucket, by):>16}  {rate:5.1f}%  {'#' * round(rate / 4):25}  {tests:,} tests")


def parse():
    parser = argparse.ArgumentParser(description="Search MOT test results stored across several processes.")
    parser.add_argument("--db", default="db", help="folder with the shards")
    commands = parser.add_subparsers(dest="command")
    for name in ("search", "passrate"):
        command = commands.add_parser(name)
        command.add_argument("--make", required=name == "passrate")
        command.add_argument("--model", required=name == "passrate", help="end with * to match the start of a name")
        if name == "search":
            for option in ("--year", "--min-miles", "--max-miles"):
                command.add_argument(option, type=int)
            command.add_argument("--limit", type=int, default=10)
        else:
            command.add_argument("--by", choices=["age", "mileage"], default="age")
    return parser.parse_args()


def main():
    comm = MPI.COMM_WORLD
    # Only process 0 reads the arguments, so a mistake prints one message and stops everyone.
    args = None
    if comm.Get_rank() == 0:
        try:
            args = parse()
        except SystemExit as stop:
            comm.bcast(None, root=0)
            raise stop
    args = comm.bcast(args, root=0)
    if args is None:
        return

    db = shard.open_shard(args.db, comm.Get_rank(), comm.Get_size())
    if not all(comm.allgather(db is not None)):
        if comm.Get_rank() == 0:
            print(f"The data was not imported for {comm.Get_size()} process(es). "
                  f"Run: mpiexec -n {comm.Get_size()} python import_data.py", file=sys.stderr)
        sys.exit(1)

    cluster = Cluster(comm, db)
    if comm.Get_rank() != 0:
        cluster.work()
        return
    try:
        options = {k: v for k, v in vars(args).items() if k not in ("command", "db", "limit", "by")}
        if args.command == "search":
            print_search(cluster, max(args.limit, 0), options)
        elif args.command == "passrate":
            print_pass_rates(cluster, args.by, options)
        else:
            from window import show  # the window needs tkinter and matplotlib, the commands do not
            show(cluster)
    finally:
        cluster.stop()


if __name__ == "__main__":
    main()
