"""One shard: the SQLite database that a single MPI process owns, and the queries it answers alone."""
import sqlite3
from datetime import date
from pathlib import Path

HERE = Path(__file__).parent

SCHEMA = """
CREATE TABLE vehicle (
    vehicle_id     INTEGER PRIMARY KEY,
    make           TEXT,
    model          TEXT,
    colour         TEXT,
    fuel_type      TEXT,
    engine_cc      INTEGER,
    first_use_date TEXT,
    first_use_year INTEGER             -- kept separately so year searches do not parse dates
);
CREATE TABLE test (
    test_id    INTEGER PRIMARY KEY,
    vehicle_id INTEGER NOT NULL REFERENCES vehicle,
    test_type  TEXT,
    test_class TEXT,
    test_date  TEXT NOT NULL,
    mileage    INTEGER,
    result     TEXT
);
"""
# Built after loading, which is faster than updating them on every insert.
INDEXES = """
CREATE INDEX vehicle_by_model ON vehicle (make, model);
CREATE INDEX vehicle_by_year  ON vehicle (first_use_year);
CREATE INDEX test_by_vehicle  ON test (vehicle_id, mileage);
CREATE INDEX test_by_mileage  ON test (mileage);
ANALYZE;
"""
COLUMNS = ["test_id", "vehicle_id", "test_date", "test_class", "test_type", "result", "mileage",
           "make", "model", "colour", "fuel_type", "engine_cc", "first_use_date"]
JOINED = "FROM test JOIN vehicle USING (vehicle_id)"


def shard_path(folder, rank, size):
    return Path(folder) / f"shard_{rank}_of_{size}.db"


def to_int(text):
    try:
        return int(text)
    except ValueError:
        return None


def to_date(text):
    """Return the date if it is a real one written as YYYY-MM-DD, else None."""
    try:
        return text if date.fromisoformat(text).isoformat() == text else None
    except ValueError:
        return None


def clean(row):
    """Turn one CSV row into (vehicle, test), or None if it cannot be used."""
    if len(row) != 14:
        return None
    (test_id, vehicle_id, tested, test_class, test_type, result, mileage,
     _postcode_area, make, model, colour, fuel, engine_cc, first_use) = (cell.strip() for cell in row)
    test_id, vehicle_id, tested = to_int(test_id), to_int(vehicle_id), to_date(tested)
    if test_id is None or vehicle_id is None or tested is None:
        return None
    first_use = to_date(first_use)
    vehicle = (vehicle_id, make.upper(), model.upper(), colour.upper(), fuel.upper(), to_int(engine_cc),
               first_use, int(first_use[:4]) if first_use else None)
    return vehicle, (test_id, vehicle_id, test_type.upper(), test_class, tested, to_int(mileage), result.upper())


def where(make=None, model=None, year=None, min_miles=None, max_miles=None):
    """Build the WHERE part from whichever filters were given. A model ending in * matches a prefix."""
    parts, values = ["1"], []
    for condition, value in [("make = ?", make and make.strip().upper()), ("first_use_year = ?", year),
                             ("mileage >= ?", min_miles), ("mileage <= ?", max_miles)]:
        if value not in (None, ""):
            parts.append(condition)
            values.append(value)
    if model and model.strip():
        model = model.strip().upper()
        if model.endswith("*"):
            # A range can use the index. LIKE cannot, and it treats % and _ specially.
            parts.append("model >= ? AND model < ?")
            values += [model[:-1], model[:-1] + "\U0010ffff"]
        else:
            parts.append("model = ?")
            values.append(model)
    return " WHERE " + " AND ".join(parts), values


def search(db, limit, **filters):
    """Return (number of matches, the first `limit` matches by test_id)."""
    condition, values = where(**filters)
    count, = db.execute(f"SELECT COUNT(*) {JOINED}{condition}", values).fetchone()
    rows = db.execute(f"SELECT {', '.join(COLUMNS)} {JOINED}{condition} ORDER BY test_id LIMIT ?",
                      values + [max(limit, 0)]).fetchall()
    return count, rows


def pass_counts(db, by, **filters):
    """Return {bucket: (passed, tested)}.

    Buckets are the vehicle's age in years, or its mileage in steps of 10,000.
    Only first tests (NT) with a pass or a fail count, so retests do not raise the rate.
    PRS means the fault was fixed within an hour, and counts as a pass.
    """
    bucket = {"age": "CAST(substr(test_date, 1, 4) AS INTEGER) - first_use_year",
              "mileage": "CASE WHEN mileage >= 0 THEN mileage / 10000 END"}[by]
    condition, values = where(**filters)
    return {b: (passed, tested) for b, passed, tested in db.execute(
        f"SELECT {bucket} AS bucket, SUM(result IN ('P', 'PRS')), COUNT(*) {JOINED}{condition}"
        " AND test_type = 'NT' AND result IN ('P', 'PRS', 'F') GROUP BY bucket HAVING bucket >= 0", values)}


def open_shard(folder, rank, size):
    path = shard_path(folder, rank, size)
    return sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True) if path.exists() else None
