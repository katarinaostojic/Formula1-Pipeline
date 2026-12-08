import pandas as pd

df = pd.read_csv(
    "data/formula1DataEngineeringDataset.csv",
    na_values=["\\N"],   # Null value
    index_col=0,
    low_memory=False,    # avoids the mixed-types DtypeWarning
)

print("Years:", df["year"].min(), "-", df["year"].max())
print()

# Keep one row per resultId to drop duplicates and see
# how many distinct results there really are
results = df.drop_duplicates("resultId")
print("fact_race_result:", len(results))  # 4502

# Composite key for a lap: the driver (driverId), the lap number (lap)
# and the race (raceId).
# Drop rows where lap is empty (not needed for this dataset but still just in case), then drop duplicates per lap
laps = df.dropna(subset=["lap"]).drop_duplicates(["raceId", "driverId", "lap"])
print("fact_lap_time:", len(laps))

# Composite key for a pit stop: raceId, driverId, stop
# (stop = the sequence number of the stop).
# Drop rows without a stop, then drop duplicates
pits = df.dropna(subset=["stop"]).drop_duplicates(["raceId", "driverId", "stop"])
print("fact_pit_stop:", len(pits))

#constructorId - team id
# driverStandingsId / constructorStandingsId uniquely identify a standings row
ds = df.dropna(subset=["driverStandingsId"]).drop_duplicates("driverStandingsId")
cs = df.dropna(subset=["constructorStandingsId"]).drop_duplicates("constructorStandingsId")
print("fact_driver_standings:", len(ds))
print("fact_constructor_standings:", len(cs))
print()

# Consistency check: does a resultId always have the same points?
# (0 means yes, so dropping duplicates is safe)
print("resultIds with more than one distinct points value:",
      (df.groupby("resultId")["points"].nunique() > 1).sum())
print("Distinct statuses:", df["status"].nunique())