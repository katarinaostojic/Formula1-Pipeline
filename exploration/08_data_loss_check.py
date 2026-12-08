"""
08_data_loss_check.py

Checks that the planned data model (silver/gold) does not lose information
from the flattened source CSV.

What it verifies:
  1. Deduplication is safe: rows that share a key are identical in every
     column we carry over (not only in points).
  2. Natural keys are unambiguous, so the surrogate IDs from the source
     (resultId, driverStandingsId, constructorStandingsId) can be dropped.
  3. Columns we drop are redundant: text times have a millisecond twin,
     and positionText in standings equals position.
  4. fastestLapTime always has the M:SS.mmm format, so it can be converted
     to milliseconds.
  5. Planned column types are large enough for the data.
  6. Dates fit into dim_date (1969-01-01 .. 2023-12-31).

Usage (run from the project root):
    python3 exploration/08_data_loss_check.py
    python3 exploration/08_data_loss_check.py path/to/file.csv

Exit code: 0 if every check passes, 1 otherwise.
"""

import sys

import pandas as pd

CSV_PATH = sys.argv[1] if len(sys.argv) > 1 else "data/formula1DataEngineeringDataset.csv"
NULL_MARKER = r"\N"

# Limits that come from the planned column types in the gold layer
LIMITS = {
    "positionText": 2,       # position_text varchar(2)
    "code": 3,               # code varchar(3)
}
DECIMAL_LIMITS = {
    "fastestLapSpeed": 3,    # numeric(6,3)
    "lat": 6,                # numeric(9,6)
    "lng": 6,                # numeric(9,6)
    "points": 1,             # numeric(4,1) / numeric(5,1)
}
DIM_DATE_START = pd.Timestamp("1969-01-01")
DIM_DATE_END = pd.Timestamp("2023-12-31")

RESULT_COLS = [
    "raceId", "driverId", "constructorId", "statusId", "grid", "position",
    "positionText", "positionOrder", "points", "laps", "time", "milliseconds",
    "fastestLap", "rank", "fastestLapTime", "fastestLapSpeed", "number",
]
LAP_COLS = ["position_laptimes", "time_laptimes", "milliseconds_laptimes"]
PIT_COLS = ["lap_pitstops", "time_pitstops", "duration", "milliseconds_pitstops"]
DRIVER_STANDINGS_COLS = [
    "raceId", "driverId", "points_driverstandings", "position_driverstandings",
    "positionText_driverstandings", "wins",
]
CONSTRUCTOR_STANDINGS_COLS = [
    "raceId", "constructorId", "points_constructorstandings",
    "position_constructorstandings", "positionText_constructorstandings",
    "wins_constructorstandings",
]

outcomes = []  # list of (ok, label, detail)


def record(ok, label, detail=""):
    outcomes.append(ok)
    status = "PASS" if ok else "FAIL"
    print(f"[{status}] {label}" + (f": {detail}" if detail else ""))


def check_identical(label, data, key, cols):
    """Every column in `cols` must have exactly one value per `key`."""
    varying = (data.groupby(key)[cols].nunique(dropna=False) > 1).sum()
    varying = varying[varying > 0]
    if varying.empty:
        record(True, label)
    else:
        record(False, label, f"columns with differing values: {varying.to_dict()}")


def check_key_unique(label, data, key, id_col):
    """The natural key must map to exactly one source ID."""
    ambiguous = (data.groupby(key)[id_col].nunique() > 1).sum()
    record(ambiguous == 0, label, f"{ambiguous} ambiguous keys" if ambiguous else "")


def max_decimals(series):
    parts = series.dropna().str.split(".").str[1]
    return int(parts.str.len().max()) if parts.notna().any() else 0


def main():
    df = pd.read_csv(CSV_PATH, na_values=[NULL_MARKER], low_memory=False)
    print(f"Rows: {len(df)}, columns: {df.shape[1]} (first column: {df.columns[0]!r})\n")

    # 1. Deduplication is safe
    print("-- 1. Deduplication")
    check_identical("results are identical per resultId", df, "resultId", RESULT_COLS)
    laps = df[df["lap"].notna()]
    check_identical("laps are identical per (raceId, driverId, lap)",
                    laps, ["raceId", "driverId", "lap"], LAP_COLS)
    pits = df[df["stop"].notna()]
    check_identical("pit stops are identical per (raceId, driverId, stop)",
                    pits, ["raceId", "driverId", "stop"], PIT_COLS)
    driver_st = df[df["driverStandingsId"].notna()]
    check_identical("driver standings are identical per driverStandingsId",
                    driver_st, "driverStandingsId", DRIVER_STANDINGS_COLS)
    constructor_st = df[df["constructorStandingsId"].notna()]
    check_identical("constructor standings are identical per constructorStandingsId",
                    constructor_st, "constructorStandingsId", CONSTRUCTOR_STANDINGS_COLS)

    # 2. Natural keys are unambiguous
    print("\n-- 2. Natural keys")
    check_key_unique("one resultId per (raceId, driverId)",
                     df, ["raceId", "driverId"], "resultId")
    check_key_unique("one driverStandingsId per (raceId, driverId)",
                     driver_st, ["raceId", "driverId"], "driverStandingsId")
    check_key_unique("one constructorStandingsId per (raceId, constructorId)",
                     constructor_st, ["raceId", "constructorId"], "constructorStandingsId")

    # 3. Dropped columns are redundant
    print("\n-- 3. Dropped columns are redundant")
    results = df.drop_duplicates("resultId")
    n = (results["time"].notna() & results["milliseconds"].isna()).sum()
    record(n == 0, "time has a value but milliseconds is empty", f"{n} rows" if n else "")

    unique_laps = laps.drop_duplicates(["raceId", "driverId", "lap"])
    n = (unique_laps["time_laptimes"].notna() & unique_laps["milliseconds_laptimes"].isna()).sum()
    record(n == 0, "time_laptimes has a value but milliseconds_laptimes is empty",
           f"{n} rows" if n else "")

    unique_pits = pits.drop_duplicates(["raceId", "driverId", "stop"])
    n = (unique_pits["duration"].notna() & unique_pits["milliseconds_pitstops"].isna()).sum()
    record(n == 0, "duration has a value but milliseconds_pitstops is empty",
           f"{n} rows" if n else "")

    for label, data, suffix, id_col in [
        ("driver", driver_st, "driverstandings", "driverStandingsId"),
        ("constructor", constructor_st, "constructorstandings", "constructorStandingsId"),
    ]:
        unique = data.drop_duplicates(id_col)
        text = pd.to_numeric(unique[f"positionText_{suffix}"], errors="coerce")
        number = pd.to_numeric(unique[f"position_{suffix}"], errors="coerce")
        n = ((text != number) & unique[f"positionText_{suffix}"].notna()).sum()
        record(n == 0, f"positionText equals position in {label} standings",
               f"{n} rows differ" if n else "")

    # 4. fastestLapTime format
    print("\n-- 4. fastestLapTime format")
    fastest = results["fastestLapTime"].dropna()
    n = (~fastest.str.match(r"^\d+:\d{2}\.\d{3}$")).sum()
    record(n == 0, "fastestLapTime matches M:SS.mmm", f"{n} values differ" if n else "")

    # 5. Column types are large enough
    print("\n-- 5. Column sizes")
    text_cols = list(LIMITS) + list(DECIMAL_LIMITS) + ["alt"]
    raw = pd.read_csv(CSV_PATH, dtype=str, na_values=[NULL_MARKER],
                      usecols=sorted(set(text_cols))).drop_duplicates()
    for col, limit in LIMITS.items():
        longest = int(raw[col].dropna().str.len().max())
        record(longest <= limit, f"max length of {col}", f"{longest} (limit {limit})")
    for col, limit in DECIMAL_LIMITS.items():
        decimals = max_decimals(raw[col])
        record(decimals <= limit, f"max decimals of {col}", f"{decimals} (limit {limit})")
    n = (~raw["alt"].dropna().str.fullmatch(r"-?\d+")).sum()
    record(n == 0, "alt is always an integer", f"{n} values differ" if n else "")

    # 6. Dates fit into dim_date
    print("\n-- 6. Dates fit into dim_date")
    for col in ["dob", "date"]:
        dates = pd.to_datetime(df[col].dropna())
        ok = dates.min() >= DIM_DATE_START and dates.max() <= DIM_DATE_END
        record(ok, f"{col} is inside {DIM_DATE_START.date()} .. {DIM_DATE_END.date()}",
               f"{dates.min().date()} .. {dates.max().date()}")

    failed = outcomes.count(False)
    print(f"\n{len(outcomes) - failed}/{len(outcomes)} checks passed.")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())