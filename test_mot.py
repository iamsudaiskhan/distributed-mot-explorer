import shutil
import sqlite3
import subprocess
import sys

import pytest
from mpi4py import MPI

import import_data
import make_sample
import shard
from explorer import Cluster

GOOD = ["1", "7", "2021-03-04", "4", "nt", "p", "50000", "XX", "Ford", "Focus", "blue", "PE", "1560", "2014-01-02"]


def changed(**cells):
    row = GOOD[:]
    for name, value in cells.items():
        row[make_sample.HEADER.index(name)] = value
    return row


def build(rows):
    db = sqlite3.connect(":memory:")
    db.executescript(shard.SCHEMA)
    for vehicle, test in map(shard.clean, rows):
        db.execute("INSERT OR IGNORE INTO vehicle VALUES (?, ?, ?, ?, ?, ?, ?, ?)", vehicle)
        db.execute("INSERT INTO test VALUES (?, ?, ?, ?, ?, ?, ?)", test)
    db.executescript(shard.INDEXES)
    return db


def mpi(processes, *command):
    return subprocess.run(["mpiexec", "-n", str(processes), sys.executable, *map(str, command)],
                          capture_output=True, text=True, timeout=120)


@pytest.fixture(scope="session")
def folder(tmp_path_factory):
    folder = tmp_path_factory.mktemp("mot")
    make_sample.write(folder / "data", files=5, rows=600)
    for processes in (1, 2, 3):
        result = mpi(processes, "import_data.py", "--data", folder / "data", "--db", folder / "db")
        assert "Loaded 3,000 tests (0 rejected)" in result.stdout, result.stderr
    return folder


def test_clean_keeps_a_good_row():
    vehicle, test = shard.clean(GOOD)
    assert vehicle == (7, "FORD", "FOCUS", "BLUE", "PE", 1560, "2014-01-02", 2014)
    assert test == (1, 7, "NT", "4", "2021-03-04", 50000, "P")


@pytest.mark.parametrize("row", [GOOD[:-1], GOOD + [""], changed(test_id="x"), changed(vehicle_id=""),
                                 changed(test_date="2021-02-30"), changed(test_date="04/03/2021")])
def test_clean_rejects_rows_it_cannot_use(row):
    assert shard.clean(row) is None


def test_clean_keeps_rows_with_missing_details():
    vehicle, test = shard.clean(changed(test_mileage="", first_use_date="", cylinder_capacity=""))
    assert vehicle[5:] == (None, None, None) and test[5] is None


def test_files_are_shared_fairly():
    assert import_data.share_out({"a": 5, "b": 9, "c": 4, "d": 1}, 2) == [["b", "d"], ["a", "c"]]
    assert import_data.share_out({"a": 5}, 3) == [["a"], [], []]


def test_first_details_of_a_vehicle_are_kept(tmp_path):
    rows = [make_sample.HEADER, changed(test_id="5"), changed(test_id="2", colour="red")]
    (tmp_path / "x.csv").write_text("\n".join(map(",".join, rows)))
    db = sqlite3.connect(":memory:")
    db.executescript(shard.SCHEMA + import_data.WAITING)
    import_data.load(db, tmp_path / "x.csv")
    db.executescript(import_data.SORT)
    assert db.execute("SELECT colour FROM vehicle").fetchall() == [("BLUE",)]


def test_big_files_are_cut_into_pieces():
    assert import_data.cut({"a": 25, "b": 10, "c": 0}, piece=10) == {
        ("a", 0, 10): 10, ("a", 10, 20): 10, ("a", 20, 25): 5, ("b", 0, 10): 10}


def test_every_line_is_read_once_wherever_the_file_is_cut(tmp_path):
    path = tmp_path / "x.csv"
    text = "\n".join([",".join(make_sample.HEADER)] + [",".join(changed(test_id=str(9 ** n))) for n in range(5)])
    for content in (text, text + "\n"):
        path.write_text(content)
        for piece in range(1, len(content) + 2):
            db = sqlite3.connect(":memory:")
            db.executescript(shard.SCHEMA + import_data.WAITING)
            loads = [import_data.load(db, *part) for part in import_data.cut({path: len(content)}, piece)]
            assert (sum(good for good, _ in loads), sum(bad for _, bad in loads)) == (5, 0)
            db.executescript(import_data.SORT)
            assert [i for i, in db.execute("SELECT test_id FROM test ORDER BY 1")] == [9 ** n for n in range(5)]


@pytest.mark.parametrize("delimiter", [",", "|"])
def test_commas_and_quotes_inside_cells(tmp_path, delimiter):
    colour = '"SILVER, \\"TWO\\" TONE"'
    lines = [delimiter.join(make_sample.HEADER), delimiter.join(changed(colour=colour)), "broken row"]
    (tmp_path / "x.csv").write_text("\n".join(lines))
    db = sqlite3.connect(":memory:")
    db.executescript(shard.SCHEMA + import_data.WAITING)
    assert import_data.load(db, tmp_path / "x.csv") == (1, 1)
    db.executescript(import_data.SORT)
    assert db.execute("SELECT colour FROM vehicle").fetchone() == ('SILVER, "TWO" TONE',)


def test_search_filters():
    db = build([changed(test_id="1"), changed(test_id="2", vehicle_id="8", model="Focus ST", test_mileage="99"),
                changed(test_id="3", vehicle_id="9", make="Ferrari", model="458 Italia", first_use_date="2012-01-01")])

    def ids(**filters):
        count, rows = shard.search(db, 10, **filters)
        assert count == len(rows)
        return [row[0] for row in rows]
    assert ids() == [1, 2, 3]
    assert ids(make=" ford ", model="focus") == [1]
    assert ids(make="ford", model="focus*") == [1, 2]
    assert ids(model="4*") == [3]
    assert ids(model="%*") == ids(model="' OR 1=1 --") == []
    assert ids(year=2012) == [3]
    assert ids(min_miles=99, max_miles=100) == [2]
    assert ids(max_miles=-1) == ids(year=2055) == []


def test_pass_rate_rules():
    db = build([changed(test_id="1"), changed(test_id="2", test_result="PRS"), changed(test_id="3", test_result="F"),
                changed(test_id="4", test_type="RT"), changed(test_id="5", test_result="ABA"),
                changed(test_id="6", test_mileage="-5"), changed(test_id="7", test_mileage="")])
    assert shard.pass_counts(db, "age", make="ford", model="focus") == {7: (4, 5)}
    assert shard.pass_counts(db, "mileage", make="ford", model="focus") == {5: (2, 3)}


def test_rates_are_added_up_before_dividing():
    cluster = Cluster(MPI.COMM_SELF, None)
    cluster.ask = lambda name, **options: [{3: (9, 10)}, {3: (0, 1), 4: (1, 2)}]
    assert cluster.pass_rates("age") == [(3, pytest.approx(900 / 11), 11), (4, 50, 2)]


@pytest.mark.parametrize("command", [
    ["search", "--make", "ford", "--limit", "40"], ["search", "--min-miles", "90000", "--limit", "7"],
    ["search", "--year", "2055"], ["passrate", "--make", "kia", "--model", "rio"],
    ["passrate", "--make", "ferrari", "--model", "458*", "--by", "mileage"]])
def test_same_answer_with_any_number_of_processes(folder, command):
    def answer(processes):
        result = mpi(processes, "explorer.py", "--db", folder / "db", *command)
        assert result.returncode == 0, result.stderr
        first, *rest = result.stdout.splitlines()
        return first.split(" (")[0], rest
    assert answer(1) == answer(2) == answer(3)


def test_error_in_one_process_reaches_the_user(folder):
    broken = folder / "broken"
    shutil.copytree(folder / "db", broken)
    with sqlite3.connect(broken / "shard_1_of_2.db") as db:
        db.execute("DROP TABLE test")
    result = mpi(2, "explorer.py", "--db", broken, "search", "--make", "ford")
    assert result.returncode != 0 and "process 1: no such table" in result.stderr


@pytest.mark.parametrize("processes, command, message", [
    (4, ["search"], "was not imported for 4"), (2, ["passrate", "--make", "ford"], "required: --model")])
def test_mistakes_stop_every_process(folder, processes, command, message):
    result = mpi(processes, "explorer.py", "--db", folder / "db", *command)
    assert result.returncode != 0 and message in result.stderr
